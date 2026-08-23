package com.rikkei.retail.crm.service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.ai.document.Document;
import org.springframework.ai.reader.markdown.MarkdownDocumentReader;
import org.springframework.ai.reader.markdown.config.MarkdownDocumentReaderConfig;
import org.springframework.ai.transformer.splitter.TokenTextSplitter;
import org.springframework.ai.vectorstore.VectorStore;
import org.springframework.core.io.Resource;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Service thực thi ETL Pipeline nạp tài liệu nghiệp vụ CRM (Markdown) vào Supabase pgvector.
 * <p>
 * Hệ thống: Rikkei CRM Ticket Assistant (Giai đoạn 2 — Implementation).
 * Áp dụng chiến lược TokenTextSplitter tối ưu và gắn Metadata động phục vụ truy vấn RAG.
 * </p>
 */
@Service
public class DocumentIngestionService {

    private static final Logger log = LoggerFactory.getLogger(DocumentIngestionService.class);

    // Cấu hình tham số phân mảnh tối ưu cho tài liệu quy trình CRM
    private static final int DEFAULT_CHUNK_SIZE = 600;
    private static final int MIN_CHUNK_SIZE_CHARS = 120;
    private static final int MIN_CHUNK_LENGTH_TO_EMBED = 5;
    private static final int MAX_NUM_CHUNKS = 10000;
    private static final boolean KEEP_SEPARATOR = true;

    private final VectorStore vectorStore;

    /**
     * Khởi tạo Service thông qua Constructor Injection (thay thế @Autowired trên field).
     *
     * @param vectorStore Bean VectorStore quản lý kết nối tới Supabase pgvector
     */
    public DocumentIngestionService(VectorStore vectorStore) {
        this.vectorStore = vectorStore;
    }

    /**
     * Nạp tài liệu Markdown vào VectorStore với category mặc định.
     *
     * @param resource Tài nguyên file Markdown nguồn
     * @return Số lượng chunk vector đã nạp thành công
     */
    @Transactional(rollbackFor = Exception.class)
    public int ingest(Resource resource) {
        return ingest(resource, "CRM_POLICY");
    }

    /**
     * Nạp tài liệu Markdown vào VectorStore kèm phân loại category và metadata động.
     * Phương thức được bao bọc bởi @Transactional để đảm bảo tính nhất quán (Atomicity) khi ghi dữ liệu.
     *
     * @param resource File tài liệu Markdown nguồn
     * @param category Phân loại nghiệp vụ của tài liệu (ví dụ: WARRANTY, SHIPPING_DISPUTE, RETURN_POLICY)
     * @return Số lượng chunk vector đã nạp thành công
     */
    @Transactional(rollbackFor = Exception.class)
    public int ingest(Resource resource, String category) {
        log.info("========== BẮT ĐẦU PIPELINE NẠP TÀI LIỆU CRM VÀO SUPABASE PGVECTOR ==========");

        // 1. Kiểm tra phòng thủ (Defensive Validation) tính hợp lệ của Resource
        if (resource == null) {
            log.error("Lỗi Ingestion: Đối tượng Resource đầu vào bị NULL.");
            throw new IllegalArgumentException("Resource tài liệu không được để null");
        }

        try {
            if (!resource.exists() || !resource.isReadable()) {
                String filename = resource.getFilename() != null ? resource.getFilename() : "UNKNOWN_FILE";
                log.error("Lỗi Ingestion: File tài liệu [{}] không tồn tại hoặc không thể đọc được.", filename);
                throw new FileNotFoundException("Tài liệu không tồn tại hoặc không có quyền đọc: " + filename);
            }
        } catch (IOException e) {
            log.error("Lỗi I/O khi kiểm tra tài liệu: {}", e.getMessage(), e);
            throw new RuntimeException("Lỗi truy xuất tài nguyên file: " + e.getMessage(), e);
        }

        String sourceFileName = resource.getFilename() != null ? resource.getFilename() : "unnamed_document.md";
        String resolvedCategory = (category != null && !category.isBlank()) ? category.trim() : "GENERAL_CRM";

        log.info("Tài liệu nguồn: [{}] | Chuyên mục: [{}]", sourceFileName, resolvedCategory);

        try {
            // 2. Cấu hình MarkdownDocumentReader để trích xuất cấu trúc Markdown
            MarkdownDocumentReaderConfig readerConfig = MarkdownDocumentReaderConfig.builder()
                    .withHorizontalRuleCreateDocument(true) // Phân tách theo đường kẻ ngang ---
                    .withIncludeCodeBlock(true)            // Bảo toàn code block / bảng dữ liệu kỹ thuật
                    .withIncludeBlockquote(true)           // Giữ nguyên trích dẫn lưu ý quan trọng
                    .withAdditionalMetadata("source_file", sourceFileName)
                    .withAdditionalMetadata("category", resolvedCategory)
                    .build();

            MarkdownDocumentReader reader = new MarkdownDocumentReader(resource, readerConfig);
            List<Document> rawDocuments = reader.read();

            if (rawDocuments == null || rawDocuments.isEmpty()) {
                log.warn("Cảnh báo Ingestion: Tài liệu [{}] rỗng hoặc không trích xuất được Document nào.", sourceFileName);
                return 0;
            }

            log.info("Trích xuất thành công {} Document thô từ tài liệu [{}]", rawDocuments.size(), sourceFileName);

            // 3. Bổ sung Dynamic Metadata phong phú cho từng Document trước khi phân mảnh
            String ingestionTimestamp = Instant.now().toString();
            List<Document> enrichedDocuments = rawDocuments.stream()
                    .map(doc -> {
                        Map<String, Object> metadata = new HashMap<>(doc.getMetadata());
                        metadata.put("source_file", sourceFileName);
                        metadata.put("category", resolvedCategory);
                        metadata.put("ingested_at", ingestionTimestamp);
                        metadata.put("doc_format", "MARKDOWN");
                        return new Document(doc.getId(), doc.getContent(), metadata);
                    })
                    .toList();

            // 4. Cấu hình TokenTextSplitter với các tham số tối ưu theo đề bài
            // chunkSize = 600, minChunkSizeChars = 120, minChunkLengthToEmbed = 5, maxTokens = 10000, keepSeparator = true
            TokenTextSplitter splitter = new TokenTextSplitter(
                    DEFAULT_CHUNK_SIZE,
                    MIN_CHUNK_SIZE_CHARS,
                    MIN_CHUNK_LENGTH_TO_EMBED,
                    MAX_NUM_CHUNKS,
                    KEEP_SEPARATOR
            );

            List<Document> splitChunks = splitter.apply(enrichedDocuments);

            if (splitChunks == null || splitChunks.isEmpty()) {
                log.warn("Cảnh báo: Sau khi phân mảnh, không có chunk nào thỏa mãn điều kiện minChunkSizeChars = {}.", MIN_CHUNK_SIZE_CHARS);
                return 0;
            }

            // Gán thêm index thứ tự cho từng chunk phục vụ truy vết
            for (int i = 0; i < splitChunks.size(); i++) {
                splitChunks.get(i).getMetadata().put("chunk_index", i + 1);
                splitChunks.get(i).getMetadata().put("total_chunks", splitChunks.size());
            }

            log.info("Phân mảnh hoàn tất: Tạo ra {} chunks chất lượng cao (chunkSize: {}, minChunkChars: {})",
                    splitChunks.size(), DEFAULT_CHUNK_SIZE, MIN_CHUNK_SIZE_CHARS);

            // 5. Nạp batch Document vào pgvector VectorStore trên Supabase
            log.info("Đang nạp {} vector embeddings vào bảng vector_store trên Supabase Cloud...", splitChunks.size());
            vectorStore.accept(splitChunks);

            log.info("========== NẠP TÀI LIỆU CRM [{}] THÀNH CÔNG (TỔNG SỐ CHUNKS: {}) ==========",
                    sourceFileName, splitChunks.size());

            return splitChunks.size();

        } catch (Exception ex) {
            log.error("LỖI NGHIÊM TRỌNG TRONG QUÁ TRÌNH NẠP TÀI LIỆU [{}]: {}", sourceFileName, ex.getMessage(), ex);
            // Ném runtime exception để kích hoạt @Transactional rollback
            throw new RuntimeException("Pipeline nạp tài liệu thất bại đối với file: " + sourceFileName + ". Nguyên nhân: " + ex.getMessage(), ex);
        }
    }
}
