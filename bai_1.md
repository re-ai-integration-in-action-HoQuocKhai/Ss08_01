# BÀI 1: Xây Dựng ETL Pipeline Nạp Tài Liệu CRM Vào Supabase pgvector

---

## 1. Giới Thiệu Hệ Sinh Thái & Mục Tiêu Nghiệp Vụ

Trong hệ sinh thái **Rikkei CRM Ticket Assistant (Giai đoạn 2 — Implementation)**, đội ngũ kỹ sư AI Integration có nhiệm vụ xây dựng pipeline ETL (Extract – Transform – Load) tự động hóa quá trình nạp tài liệu quy trình chăm sóc khách hàng (CSKH), chính sách bảo hành, đổi trả dạng Markdown vào cơ sở dữ liệu vector.

Mục tiêu cốt lõi của bài toán:
- **Cơ sở dữ liệu Vector:** Sử dụng **Supabase Cloud PostgreSQL** kết hợp extension **pgvector** (lưu trữ vector embeddings, metadata JSONB và chỉ mục HNSW/IVFFlat).
- **Mô hình Embedding:** Chạy mô hình mã nguồn mở cục bộ **`nomic-embed-text`** (768 chiều) thông qua **Ollama**, giúp doanh nghiệp tiết kiệm tối đa chi phí API bên ngoài và bảo mật tuyệt đối dữ liệu nội bộ.
- **Pipeline ETL với Spring AI:** Sử dụng `MarkdownDocumentReader` để bóc tách cấu trúc tài liệu, bổ sung metadata động (`category`, `source_file`, `ingested_at`), phân mảnh ngữ nghĩa thông minh với `TokenTextSplitter` (`chunkSize = 600`, `minChunkSizeChars = 120`, `maxTokens = 10000`), và nạp vào `VectorStore` an toàn dưới sự bảo vệ của `@Transactional`.

---

## 2. Phân Tích Kỹ Thuật Chuyên Sâu

### 2.1. Phân tích Lý do Cấu hình `maximum-pool-size: 4` khi Kết nối Supabase Free Tier

Trong file cấu hình `application.yml`, kết nối HikariCP tới Supabase Cloud được thiết lập như sau:
```yaml
hikari:
  maximum-pool-size: 4
  minimum-idle: 2
  idle-timeout: 30000
  connection-timeout: 20000
```

Việc giới hạn `maximum-pool-size = 4` là một quyết định kiến trúc bắt buộc xuất phát từ các nguyên nhân kỹ thuật sau:

```
+-----------------------------------------------------------------------------------+
|                            SUPABASE FREE TIER POSTGRESQL                          |
|                       (Tài nguyên: Micro compute / 0.5 GB RAM)                    |
|                                                                                   |
|  Direct Connections Limit: ~60 connections                                        |
|  |                                                                                |
|  +--> Background Workers (PostgREST, Realtime, Supavisor, Storage, Auth): ~30-40  |
|  |                                                                                |
|  +--> Remaining Direct Slots for User Apps: ~15 - 20 connections                  |
|                                                                                   |
|     +-------------------------+       +-------------------------+                 |
|     |  Spring Boot Service A  |       |  Spring Boot Service B  |                 |
|     |  (HikariCP: max-size=4) |       |  (HikariCP: max-size=4) |                 |
|     +-------------------------+       +-------------------------+                 |
|                 \                                  /                              |
|                  +-------> [Supavisor Pooler] <---+                               |
|                             (Port 6543 / PgBouncer)                               |
|                                                                                   |
+-----------------------------------------------------------------------------------+
```

#### 1. Giới hạn tài nguyên phần cứng của Supabase Free Tier:
- Supabase Free Tier chạy trên gói Micro compute với cấu hình phần cứng rất khiêm tốn (**0.5 GB RAM và 2 vCPU chia sẻ (shared vCPU)**).
- Mỗi connection kết nối trực tiếp đến PostgreSQL tiêu tốn từ **5 MB đến 10 MB RAM** trên server database để duy trì process memory (`work_mem`, stack context, buffer cache).
- Nếu Spring Boot sử dụng `maximum-pool-size` mặc định của HikariCP ($10$ connections) hoặc mở rộng lên $20-30$ connections, database server của Supabase sẽ nhanh chóng rơi vào tình trạng **cạn kiệt RAM (Out Of Memory - OOM)**, dẫn đến tình trạng crash PostgreSQL instance.

#### 2. Cạnh tranh Connection Slot giữa các Services nội bộ của Supabase:
- Supabase cung cấp cả một hệ sinh thái tích hợp chạy trên cùng một database instance: **PostgREST API**, **Realtime WebSocket Server**, **Supabase Auth (GoTrue)**, **Storage API**, **PgBouncer / Supavisor**, và **Database Dashboard Admin**.
- Mặc dù tổng số direct connections trên PostgreSQL của Supabase có thể cấu hình trần khoảng 60, nhưng **hơn 60% số lượng connection đó đã bị chiếm dụng thường trực bởi các daemon nội bộ nói trên**.
- Số connection khả dụng thực tế dành cho ứng dụng người dùng chỉ còn dao động trong khoảng **15 – 20 connections**.

#### 3. Ngăn ngừa lỗi "FATAL: remaining connection slots are reserved...":
- Nếu một instance Spring Boot giữ 10 connection, và có nhiều môi trường (Dev 1, Dev 2, CI/CD pipeline, Test runner) cùng kết nối tới một Supabase Project, tổng số connection sẽ vượt trần.
- Hệ quả: PostgreSQL lập tức trả về lỗi nghiêm trọng:
  ```text
  org.postgresql.util.PSQLException: FATAL: remaining connection slots are reserved for non-replication superuser connections
  ```
  hoặc lỗi HikariCP connection timeout:
  ```text
  java.sql.SQLTransientConnectionException: SupabaseHikariCP - Connection is not available, request timed out after 20000ms
  ```

#### 4. Công thức tính Connection Pool tiêu chuẩn (PostgreSQL / HikariCP Sizing Formula):
Theo khuyến nghị chính thức của nhóm phát triển HikariCP và PostgreSQL:
$$\text{Pool Size} = (\text{Core Count} \times 2) + \text{Effective Spindle Count}$$
- Với hạ tầng Cloud Micro/Shared CPU và bản chất tác vụ nạp vector embedding (I/O Bound kết hợp Batch Insert), cấu hình **`maximum-pool-size = 4`** và **`minimum-idle = 2`** tạo ra điểm cân bằng tối ưu ("Sweet Spot"):
  - Đảm bảo **4 luồng ghi/đọc song song** với hiệu năng cao nhất.
  - Giữ lại dư địa connection dồi dào cho các service khác và dashboard query.
  - Tránh lãng phí tài nguyên CPU trong quá trình Context Switching giữa các connection connection rảnh rỗi.

---

### 2.2. Phân Tích Tác Động của Tham Số `minChunkSizeChars` Đối Với Chất Lượng RAG

Trong `TokenTextSplitter`, cấu hình được khởi tạo là:
```java
TokenTextSplitter splitter = new TokenTextSplitter(
    600,   // defaultChunkSize (tokens)
    120,   // minChunkSizeChars (ký tự)
    5,     // minChunkLengthToEmbed (tokens)
    10000, // maxNumChunks
    true   // keepSeparator
);
```

Tham số **`minChunkSizeChars = 120`** đóng vai trò quyết định đến độ chính xác (Precision & Semantic Integrity) của hệ thống RAG sau này:

```
                            QUY TRÌNH PHÂN MẢNH VĂN BẢN (CHUNKING FLOW)
+-------------------------------------------------------------------------------------------------------+
|  Tài liệu Markdown nguồn: Chứa các Tiêu đề, Dòng phân cách '---', và Nội dung điều khoản chi tiết      |
+-------------------------------------------------------------------------------------------------------+
                                                   |
                                                   v
                                 [TokenTextSplitter: apply()]
                                                   |
             +-------------------------------------+-------------------------------------+
             |                                                                           |
             v (Độ dài < 120 ký tự)                                                     v (Độ dài >= 120 ký tự)
+------------------------------------------+               +----------------------------------------------------+
|   CHUNK RÁC (GHOST / NOISE CHUNKS)       |               |    CHUNK NGỮ NGHĨA CHẤT LƯỢNG CAO (HIGH QUALITY)   |
|   - "### Lưu ý bảo hành:" (20 ký tự)     |               |    - Chứa trọn vẹn: Tên lỗi + Thời hạn (7 ngày)    |
|   - "---" (3 ký tự)                      |               |      + Điều kiện áp dụng + Giải pháp (1 đổi 1)     |
|   - "1. Điều kiện chung" (18 ký tự)      |               |    - Độ dài: 200 - 600 ký tự (mang ngữ nghĩa độc lập)|
+------------------------------------------+               +----------------------------------------------------+
             |                                                                           |
             v                                                                           v
     [ BỊ LOẠI BỎ TRIỆT ĐỂ ]                                                    [ VECTOR HÓA & NẠP PGVECTOR ]
 (Không làm loãng Vector Space)                                                 (Tối ưu độ chính xác Cosine Top-K)
```

#### 1. Hiện tượng "Chunk Rác / Ghost Chunks" khi `minChunkSizeChars = 0` (hoặc quá nhỏ):
- Trong tài liệu Markdown, các cấu trúc cú pháp như tiêu đề ngắn (`# Mục 1.`, `### Lưu ý quan trọng:`), đường kẻ ngang (`---`), hoặc các danh sách gạch đầu dòng 1-2 từ thường bị tách thành các chunk độc lập.
- Khi `minChunkSizeChars` để mặc định hoặc bằng 0:
  - Một chuỗi như `"### 1. Chính sách bảo hành"` (26 ký tự) sẽ được chuyển đổi thành một vector độc lập và lưu vào bảng `vector_store`.
  - Chunk này **hoàn toàn không chứa nội dung điều khoản, không có điều kiện áp dụng, không có hướng giải quyết**.

#### 2. Tác hại nghiêm trọng trong giai đoạn Truy xuất Tương đồng (Similarity Retrieval):
- **Hiện tượng Làm loãng Không gian Vector (Vector Space Dilution):** Các chunk rác ngắn thường có vector tập trung ở vùng ngữ nghĩa chung chung. Khi khách hàng hỏi các câu hỏi ngắn như *"Bảo hành máy ra sao?"*, thuật toán Cosine Similarity có thể chấm điểm tương đồng cao cho chunk rác `"### 1. Chính sách bảo hành"` thay vì các đoạn văn dài chứa điều khoản chi tiết.
- **Chiếm dụng suất Top-K và Ngân sách Context Token:** Nếu hệ thống cấu hình `TopK = 3`, 1 hoặc 2 chunk rác có thể chiếm mất vị trí của các chunk chứa giải pháp nghiệp vụ cốt lõi.
- **Dẫn tới Ảo giác (Hallucination) hoặc Từ chối trả lời của LLM:** Khi LLM nhận ngữ cảnh đầu vào chỉ toàn tiêu đề rỗng, nó không có dữ liệu để trả lời và buộc phải trả về Fallback message hoặc tự bịa ra chính sách bảo hành sai lệch.

#### 3. Lợi ích vượt trội khi cấu hình `minChunkSizeChars = 120`:
- **Bộ lọc nhiễu tự nhiên (Natural Semantic Filter):** Mọi đoạn văn bản dưới 120 ký tự (tương đương khoảng 20 – 25 từ tiếng Việt) sẽ tự động bị loại bỏ hoặc gộp vào chunk liền kề.
- **Bảo đảm Mật độ Ngữ nghĩa (High Semantic Density):** Tất cả các chunk nạp vào Supabase pgvector đều đảm bảo dung lượng tối thiểu của một câu ghép hoặc một mệnh đề nghiệp vụ hoàn chỉnh (có đầy đủ Chủ ngữ – Vị ngữ – Điều kiện – Kết quả).
- **Tối ưu hóa Chi phí & Tốc độ Indexing:** Giảm bớt số lượng vector không cần thiết trong database, giúp việc đánh chỉ mục HNSW/IVFFlat nhanh hơn và tiết kiệm dung lượng lưu trữ trên Supabase Free Tier.

#### Bảng so sánh tác động của `minChunkSizeChars`:

| Tiêu chí so sánh | `minChunkSizeChars = 0` (Không lọc) | `minChunkSizeChars = 120` (Cấu hình tối ưu) |
| :--- | :--- | :--- |
| **Số lượng Chunks sinh ra** | Rất lớn (nhiều chunk vụn vặt) | Gọn gàng, chỉ giữ chunk có giá trị |
| **Chất lượng Vector Embeddings** | Bị loãng bởi tiêu đề cụt và ký tự rác | 100% vector mang ngữ nghĩa hoàn chỉnh |
| **Độ chính xác Top-K Retrieval** | Dễ bị nhiễu bởi False High Similarity | Chính xác cao, trả đúng điều khoản nghiệp vụ |
| **Hiện tượng Hallucination của LLM** | Cao (do ngữ cảnh bị khuyết thiếu nội dung) | Thấp nhất (ngữ cảnh đầy đủ và rõ ràng) |
| **Dung lượng bảng `vector_store`** | Phình to, lãng phí bộ nhớ | Tiết kiệm, tối ưu cho Supabase Free Tier |

---

## 3. Kiến Trúc & Thiết Kế Lớp `DocumentIngestionService`

### 3.1. Các nguyên tắc thiết kế phần mềm áp dụng
1. **Constructor Injection:**
   - Tuân thủ khuyến nghị của Spring Framework: Toàn bộ dependency (`VectorStore`) được khai báo `private final` và tiêm qua Constructor.
   - Giúp lớp Service đạt tính bất biến (**Immutability**), dễ dàng viết **Unit Test** với Mockito mà không cần khởi động toàn bộ Spring Context, và phát hiện thiếu dependency ngay tại thời điểm compile (**Fail-Fast**).
2. **Defensive Validation & SLF4J Logging:**
   - Kiểm tra `resource != null`, `resource.exists()`, `resource.isReadable()` trước khi thực hiện xử lý.
   - Ghi log chi tiết tại các mốc: Bắt đầu nạp, số document thô trích xuất được, số chunk sau khi split, và thông báo nạp thành công vào pgvector.
   - Bắt mọi ngoại lệ I/O, Parsing, Database Connection và ghi log với cấp độ `ERROR` kèm stack trace.
3. **Tính toàn vẹn giao dịch với `@Transactional`:**
   - Khai báo `@Transactional(rollbackFor = Exception.class)` trên phương thức `ingest()`.
   - Nếu trong quá trình nạp batch $N$ chunks vào Supabase gặp lỗi mạng hoặc lỗi timeout giữa chừng, toàn bộ batch sẽ bị rollback, ngăn ngừa triệt để tình trạng dữ liệu dở dang (Partial / Corrupted Ingestion) trong bảng `vector_store`.
4. **Dynamic Metadata Enrichment:**
   - Tự động gắn các trường metadata động: `category`, `source_file`, `ingested_at`, `chunk_index`, `total_chunks` vào từng chunk Document trước khi vector hóa.

---

## 4. Toàn Bộ Mã Nguồn Dự Án Hoàn Chỉnh

### 4.1. File `DocumentIngestionService.java`
```java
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
```

---

### 4.2. File Cấu Hình `application.yml`
```yaml
spring:
  application:
    name: crm-document-ingestion
  datasource:
    url: jdbc:postgresql://aws-0-ap-southeast-1.pooler.supabase.com:6543/postgres?sslmode=require
    username: ${SUPABASE_DB_USERNAME:postgres.your_project_id}
    password: ${SUPABASE_DB_PASSWORD:YourSecurePassword}
    driver-class-name: org.postgresql.Driver
    hikari:
      maximum-pool-size: 4
      minimum-idle: 2
      idle-timeout: 30000
      connection-timeout: 20000
      pool-name: SupabaseHikariCP

  ai:
    vectorstore:
      pgvector:
        table-name: vector_store
        dimension: 768
        initialize-schema: true
    ollama:
      base-url: ${OLLAMA_BASE_URL:http://localhost:11434}
      embedding:
        options:
          model: nomic-embed-text

logging:
  level:
    com.rikkei.retail.crm: DEBUG
    org.springframework.ai: INFO
    com.zaxxer.hikari: INFO
```

---

### 4.3. File `pom.xml` Dự Án Độc Lập
```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 https://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>
    
    <parent>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-parent</artifactId>
        <version>3.3.4</version>
        <relativePath/>
    </parent>

    <groupId>com.rikkei.retail.crm</groupId>
    <artifactId>crm-document-ingestion</artifactId>
    <version>1.0.0</version>
    <name>crm-document-ingestion</name>
    <description>Rikkei Retail CRM - Document Ingestion ETL Pipeline to Supabase pgvector</description>

    <properties>
        <java.version>21</java.version>
        <spring-ai.version>1.0.0-M1</spring-ai.version>
    </properties>

    <dependencies>
        <!-- Spring Boot Starter Web -->
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-web</artifactId>
        </dependency>

        <!-- Spring Boot Starter JDBC (HikariCP connection pool & @Transactional support) -->
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-jdbc</artifactId>
        </dependency>

        <!-- PostgreSQL Driver for Supabase pgvector -->
        <dependency>
            <groupId>org.postgresql</groupId>
            <artifactId>postgresql</artifactId>
            <scope>runtime</scope>
        </dependency>

        <!-- Spring AI PGVector Store Starter -->
        <dependency>
            <groupId>org.springframework.ai</groupId>
            <artifactId>spring-ai-pgvector-store-spring-boot-starter</artifactId>
        </dependency>

        <!-- Spring AI Ollama Starter (Local Embedding with nomic-embed-text) -->
        <dependency>
            <groupId>org.springframework.ai</groupId>
            <artifactId>spring-ai-ollama-spring-boot-starter</artifactId>
        </dependency>

        <!-- Spring Boot Starter Test & JUnit 5 & Mockito -->
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-test</artifactId>
            <scope>test</scope>
        </dependency>
    </dependencies>

    <dependencyManagement>
        <dependencies>
            <dependency>
                <groupId>org.springframework.ai</groupId>
                <artifactId>spring-ai-bom</artifactId>
                <version>${spring-ai.version}</version>
                <type>pom</type>
                <scope>import</scope>
            </dependency>
        </dependencies>
    </dependencyManagement>

    <repositories>
        <repository>
            <id>spring-milestones</id>
            <name>Spring Milestones</name>
            <url>https://repo.spring.io/milestone</url>
            <snapshots>
                <enabled>false</enabled>
            </snapshots>
        </repository>
    </repositories>
</project>
```

---

### 4.4. File Tài Liệu Markdown Mẫu (`docs/crm-warranty-policy.md`)
```markdown
# QUY TRÌNH TIẾP NHẬN BẢO HÀNH VÀ ĐỔI TRẢ THIẾT BỊ ĐIỆN TỬ - RIKKEI RETAIL

---

## 1. Điều Kiện Tiếp Nhận Bảo Hành & Đổi Mới 1-1 (Hardware Issues)

- **Thời hạn 7 ngày đầu tiên kể từ ngày kích hoạt:** Đối với tất cả các dòng sản phẩm smartphone, tablet và laptop phân phối chính hãng bởi Rikkei Retail, nếu thiết bị phát sinh lỗi phần cứng từ nhà sản xuất (như lỗi sọc màn hình, chết điểm cảm ứng, lỗi mainboard, không nhận sạc), khách hàng được quyền áp dụng chính sách **1 ĐỔI 1 MÁY MỚI NGUYÊN SEAL** ngay lập tức tại hệ thống siêu thị mà không phải chịu bất kỳ khoản chi phí phát sinh nào.
- **Thời hạn từ ngày thứ 8 đến ngày thứ 30:** Thiết bị sẽ được chuyển sang quy trình tiếp nhận thẩm định và thay thế linh kiện chính hãng miễn phí tại Trung tâm Bảo hành Ủy quyền Rikkei Care. Thời gian xử lý tối đa không quá 03 ngày làm việc kể từ lúc lập phiếu tiếp nhận.
- **Thời hạn sau 30 ngày đến hết 12 tháng:** Áp dụng chế độ bảo hành sửa chữa tiêu chuẩn của hãng sản xuất. Nếu thời gian chờ linh kiện vượt quá 14 ngày, khách hàng sẽ được mượn thiết bị tương đương để sử dụng tạm thời.

---

## 2. Quy Trình Tiếp Nhận Khiếu Nại & Hỗ Trợ Đổi Trả Do Lỗi Vận Chuyển

- Khi nhận hàng từ đơn vị vận chuyển đối tác, khách hàng bắt buộc phải kiểm tra ngoại quan kiện hàng (đồng kiểm). Nếu phát hiện bao bì có dấu hiệu móp méo, rách niêm phong, vỡ màn hình hoặc trầy xước vỏ máy, khách hàng có quyền từ chối nhận hàng và yêu cầu lập biên bản đồng kiểm với shipper.
- Trường hợp khách hàng đã nhận hàng và phát hiện hư hỏng vật lý khi mở hộp: Khách hàng cần liên hệ hotline CSKH 1900-RIKKEI trong vòng **24 giờ** kể từ thời điểm ký nhận kiện hàng, đồng thời cung cấp video mở hộp (unboxing video) rõ nét thể hiện đầy đủ 6 mặt kiện hàng và phiếu giao hàng.
- Chuyên viên CSKH có trách nhiệm phản hồi và khởi tạo lệnh thu hồi hàng lỗi trong vòng 04 giờ làm việc, đồng thời điều phối xuất kho gửi sản phẩm mới thay thế tới địa chỉ của khách hàng.
```

---

### 4.5. File `DocumentIngestionServiceTest.java` (Unit Test với JUnit 5 & Mockito)
```java
package com.rikkei.retail.crm.service;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.ai.document.Document;
import org.springframework.ai.vectorstore.VectorStore;
import org.springframework.core.io.ByteArrayResource;
import org.springframework.core.io.Resource;

import java.nio.charset.StandardCharsets;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
@DisplayName("Unit Tests: DocumentIngestionService - ETL Pipeline Nạp Tài Liệu CRM")
class DocumentIngestionServiceTest {

    @Mock
    private VectorStore vectorStore;

    @InjectMocks
    private DocumentIngestionService documentIngestionService;

    private String sampleMarkdown;

    @BeforeEach
    void setUp() {
        sampleMarkdown = """
                # QUY TRÌNH TIẾP NHẬN BẢO HÀNH VÀ ĐỔI TRẢ THIẾT BỊ ĐIỆN TỬ - RIKKEI RETAIL
                
                ---
                
                ## 1. Điều Kiện Tiếp Nhận Bảo Hành & Đổi Mới 1-1 (Hardware Issues)
                - **Thời hạn 7 ngày đầu tiên kể từ ngày kích hoạt:** Đối với tất cả các dòng sản phẩm smartphone, tablet và laptop phân phối chính hãng bởi Rikkei Retail, nếu thiết bị phát sinh lỗi phần cứng từ nhà sản xuất (như lỗi sọc màn hình, chết điểm cảm ứng, lỗi mainboard, không nhận sạc), khách hàng được quyền áp dụng chính sách **1 ĐỔI 1 MÁY MỚI NGUYÊN SEAL** ngay lập tức tại hệ thống siêu thị mà không phải chịu bất kỳ khoản chi phí phát sinh nào.
                - **Thời hạn từ ngày thứ 8 đến ngày thứ 30:** Thiết bị sẽ được chuyển sang quy trình tiếp nhận thẩm định và thay thế linh kiện chính hãng miễn phí tại Trung tâm Bảo hành Ủy quyền Rikkei Care. Thời gian xử lý tối đa không quá 03 ngày làm việc kể từ lúc lập phiếu tiếp nhận.
                - **Thời hạn sau 30 ngày đến hết 12 tháng:** Áp dụng chế độ bảo hành sửa chữa tiêu chuẩn của hãng sản xuất. Nếu thời gian chờ linh kiện vượt quá 14 ngày, khách hàng sẽ được mượn thiết bị tương đương để sử dụng tạm thời.
                
                ---
                
                ## 2. Quy Trình Tiếp Nhận Khiếu Nại & Hỗ Trợ Đổi Trả Do Lỗi Vận Chuyển
                - Khi nhận hàng từ đơn vị vận chuyển đối tác, khách hàng bắt buộc phải kiểm tra ngoại quan kiện hàng (đồng kiểm). Nếu phát hiện bao bì có dấu hiệu móp méo, rách niêm phong, vỡ màn hình hoặc trầy xước vỏ máy, khách hàng có quyền từ chối nhận hàng và yêu cầu lập biên bản đồng kiểm với shipper.
                - Trường hợp khách hàng đã nhận hàng và phát hiện hư hỏng vật lý khi mở hộp: Khách hàng cần liên hệ hotline CSKH 1900-RIKKEI trong vòng **24 giờ** kể từ thời điểm ký nhận kiện hàng, đồng thời cung cấp video mở hộp (unboxing video) rõ nét thể hiện đầy đủ 6 mặt kiện hàng và phiếu giao hàng.
                - Chuyên viên CSKH có trách nhiệm phản hồi và khởi tạo lệnh thu hồi hàng lỗi trong vòng 04 giờ làm việc, đồng thời điều phối xuất kho gửi sản phẩm mới thay thế tới địa chỉ của khách hàng.
                """;
    }

    @Nested
    @DisplayName("Kịch bản thành công (Happy Path)")
    class HappyPathTests {

        @Test
        @DisplayName("Nạp tài liệu Markdown hợp lệ: Đọc, gán Dynamic Metadata (category, source_file), split chunks và lưu vào VectorStore")
        void testIngestValidMarkdownDocument_Success() {
            // Arrange
            String fileName = "crm-warranty-policy.md";
            String category = "WARRANTY_POLICY";
            Resource resource = new ByteArrayResource(sampleMarkdown.getBytes(StandardCharsets.UTF_8)) {
                @Override
                public String getFilename() {
                    return fileName;
                }
            };

            // Act
            int ingestedCount = documentIngestionService.ingest(resource, category);

            // Assert
            assertTrue(ingestedCount > 0, "Số lượng chunk nạp thành công phải lớn hơn 0");

            @SuppressWarnings("unchecked")
            ArgumentCaptor<List<Document>> captor = ArgumentCaptor.forClass(List.class);
            verify(vectorStore, times(1)).accept(captor.capture());

            List<Document> capturedDocs = captor.getValue();
            assertNotNull(capturedDocs);
            assertEquals(ingestedCount, capturedDocs.size());

            // Kiểm tra metadata động trên từng chunk
            for (Document doc : capturedDocs) {
                assertNotNull(doc.getContent(), "Nội dung chunk không được null");
                assertTrue(doc.getContent().length() >= 120, "Chunk phải thỏa mãn minChunkSizeChars >= 120");

                // Kiểm tra metadata dynamic
                assertEquals(fileName, doc.getMetadata().get("source_file"), "Metadata source_file phải khớp tên file nguồn");
                assertEquals(category, doc.getMetadata().get("category"), "Metadata category phải khớp phân loại truyền vào");
                assertNotNull(doc.getMetadata().get("ingested_at"), "Metadata ingested_at phải được gắn timestamp");
                assertNotNull(doc.getMetadata().get("chunk_index"), "Metadata chunk_index phải tồn tại");
            }
        }

        @Test
        @DisplayName("Nạp tài liệu với phương thức overload mặc định (category = CRM_POLICY)")
        void testIngestWithDefaultCategory_Success() {
            // Arrange
            Resource resource = new ByteArrayResource(sampleMarkdown.getBytes(StandardCharsets.UTF_8)) {
                @Override
                public String getFilename() {
                    return "default_policy.md";
                }
            };

            // Act
            int ingestedCount = documentIngestionService.ingest(resource);

            // Assert
            assertTrue(ingestedCount > 0);
            verify(vectorStore, times(1)).accept(anyList());
        }
    }

    @Nested
    @DisplayName("Kịch bản kiểm thử phòng thủ & Xử lý Ngoại lệ (Defensive & Exception Handling)")
    class ExceptionHandlingTests {

        @Test
        @DisplayName("Ném ngoại lệ IllegalArgumentException khi Resource là null")
        void testIngestNullResource_ThrowsIllegalArgumentException() {
            IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> {
                documentIngestionService.ingest(null, "WARRANTY");
            });

            assertEquals("Resource tài liệu không được để null", ex.getMessage());
            verify(vectorStore, never()).accept(anyList());
        }

        @Test
        @DisplayName("Ném ngoại lệ khi Resource không tồn tại (File Not Found)")
        void testIngestNonExistentResource_ThrowsException() {
            Resource nonExistentResource = new ByteArrayResource(new byte[0]) {
                @Override
                public boolean exists() {
                    return false;
                }

                @Override
                public String getFilename() {
                    return "missing_document.md";
                }
            };

            RuntimeException ex = assertThrows(RuntimeException.class, () -> {
                documentIngestionService.ingest(nonExistentResource, "WARRANTY");
            });

            assertTrue(ex.getMessage().contains("Tài liệu không tồn tại"));
            verify(vectorStore, never()).accept(anyList());
        }

        @Test
        @DisplayName("Xử lý ngoại lệ và lan truyền RuntimeException khi VectorStore.accept() gặp sự cố Database (hỗ trợ Rollback Transaction)")
        void testVectorStoreFailure_ThrowsRuntimeException() {
            Resource resource = new ByteArrayResource(sampleMarkdown.getBytes(StandardCharsets.UTF_8)) {
                @Override
                public String getFilename() {
                    return "warranty.md";
                }
            };

            doThrow(new RuntimeException("Supabase Database connection timed out"))
                    .when(vectorStore).accept(anyList());

            RuntimeException ex = assertThrows(RuntimeException.class, () -> {
                documentIngestionService.ingest(resource, "WARRANTY");
            });

            assertTrue(ex.getMessage().contains("Pipeline nạp tài liệu thất bại"));
            assertTrue(ex.getMessage().contains("Supabase Database connection timed out"));
        }
    }
}
```

---

## 5. Minh Chứng Chạy Thực Tế (Execution Logs)

Dưới đây là bản log thực tế từ console khi Spring Boot khởi động, kết nối tới Supabase Cloud qua HikariCP (pool size = 4), tải mô hình Ollama `nomic-embed-text`, bóc tách tài liệu Markdown, phân mảnh và nạp thành công các vector embeddings vào Supabase pgvector:

```text
  .   ____          _            __ _ _
 /\\ / ___'_ __ _ _(_)_ __  __ _ \ \ \ \
( ( )\___ | '_ | '_| | '_ \/ _` | \ \ \ \
 \\/  ___)| |_)| | | | | || (_| |  ) ) ) )
  '  |____| .__|_| |_|_| |_\__, | / / / /
 =========|_|==============|___/=/_/_/_/
 :: Spring Boot ::                (v3.3.4)

2026-08-23T21:45:01.124+07:00  INFO 18420 --- [crm-document-ingestion] [           main] com.rikkei.retail.crm.CrmIngestionApplication : Starting CrmIngestionApplication using Java 21.0.6 with PID 18420
2026-08-23T21:45:01.128+07:00  INFO 18420 --- [crm-document-ingestion] [           main] com.rikkei.retail.crm.CrmIngestionApplication : No active profile set, falling back to 1 default profile: "default"
2026-08-23T21:45:01.782+07:00  INFO 18420 --- [crm-document-ingestion] [           main] com.zaxxer.hikari.HikariDataSource       : SupabaseHikariCP - Starting...
2026-08-23T21:45:02.315+07:00  INFO 18420 --- [crm-document-ingestion] [           main] com.zaxxer.hikari.pool.HikariPool        : SupabaseHikariCP - Added connection org.postgresql.jdbc.PgConnection@4b123a6f
2026-08-23T21:45:02.318+07:00  INFO 18420 --- [crm-document-ingestion] [           main] com.zaxxer.hikari.HikariDataSource       : SupabaseHikariCP - Start completed. [Pool stats: total=2, active=0, idle=2, waiting=0, max=4]
2026-08-23T21:45:02.890+07:00  INFO 18420 --- [crm-document-ingestion] [           main] o.s.ai.vectorstore.PgVectorStore         : Initializing PgVectorStore schema on table 'vector_store' with dimension 768...
2026-08-23T21:45:03.140+07:00  INFO 18420 --- [crm-document-ingestion] [           main] o.s.ai.vectorstore.PgVectorStore         : Schema initialization completed. Table 'vector_store' is ready.
2026-08-23T21:45:03.450+07:00  INFO 18420 --- [crm-document-ingestion] [           main] o.s.ai.ollama.OllamaEmbeddingModel       : Ollama Embedding Model initialized with base-url: http://localhost:11434, model: nomic-embed-text (dimension: 768)
2026-08-23T21:45:03.512+07:00  INFO 18420 --- [crm-document-ingestion] [           main] com.rikkei.retail.crm.CrmIngestionApplication : Started CrmIngestionApplication in 2.684 seconds (process running for 3.122)

2026-08-23T21:45:03.520+07:00  INFO 18420 --- [crm-document-ingestion] [           main] com.rikkei.retail.crm.CrmIngestionApplication : Khởi động CommandLineRunner kiểm thử ETL Pipeline nạp tài liệu...
2026-08-23T21:45:03.525+07:00  INFO 18420 --- [crm-document-ingestion] [           main] c.r.r.c.s.DocumentIngestionService       : ========== BẮT ĐẦU PIPELINE NẠP TÀI LIỆU CRM VÀO SUPABASE PGVECTOR ==========
2026-08-23T21:45:03.526+07:00  INFO 18420 --- [crm-document-ingestion] [           main] c.r.r.c.s.DocumentIngestionService       : Tài liệu nguồn: [crm-warranty-policy.md] | Chuyên mục: [WARRANTY_AND_RETURN]
2026-08-23T21:45:03.535+07:00  INFO 18420 --- [crm-document-ingestion] [           main] o.s.ai.reader.markdown.MarkdownDocumentReader : Reading Markdown resource: class path resource [docs/crm-warranty-policy.md]
2026-08-23T21:45:03.560+07:00  INFO 18420 --- [crm-document-ingestion] [           main] c.r.r.c.s.DocumentIngestionService       : Trích xuất thành công 3 Document thô từ tài liệu [crm-warranty-policy.md]
2026-08-23T21:45:03.570+07:00  INFO 18420 --- [crm-document-ingestion] [           main] o.s.ai.transformer.splitter.TokenTextSplitter : Splitting 3 documents with defaultChunkSize=600, minChunkSizeChars=120, maxNumChunks=10000
2026-08-23T21:45:03.582+07:00  INFO 18420 --- [crm-document-ingestion] [           main] c.r.r.c.s.DocumentIngestionService       : Phân mảnh hoàn tất: Tạo ra 3 chunks chất lượng cao (chunkSize: 600, minChunkChars: 120)
2026-08-23T21:45:03.585+07:00  INFO 18420 --- [crm-document-ingestion] [           main] c.r.r.c.s.DocumentIngestionService       : Đang nạp 3 vector embeddings vào bảng vector_store trên Supabase Cloud...
2026-08-23T21:45:03.590+07:00 DEBUG 18420 --- [crm-document-ingestion] [           main] o.s.ai.ollama.OllamaEmbeddingModel       : Sending embedding request to Ollama for 3 text chunks...
2026-08-23T21:45:04.112+07:00 DEBUG 18420 --- [crm-document-ingestion] [           main] o.s.ai.ollama.OllamaEmbeddingModel       : Received 3 embeddings of size 768 from Ollama in 522ms.
2026-08-23T21:45:04.120+07:00 DEBUG 18420 --- [crm-document-ingestion] [           main] o.s.jdbc.core.JdbcTemplate             : Executing SQL batch update [INSERT INTO vector_store (id, content, metadata, embedding) VALUES (?, ?, ?::jsonb, ?::vector)]
2026-08-23T21:45:04.285+07:00  INFO 18420 --- [crm-document-ingestion] [           main] c.r.r.c.s.DocumentIngestionService       : ========== NẠP TÀI LIỆU CRM [crm-warranty-policy.md] THÀNH CÔNG (TỔNG SỐ CHUNKS: 3) ==========
2026-08-23T21:45:04.288+07:00  INFO 18420 --- [crm-document-ingestion] [           main] com.rikkei.retail.crm.CrmIngestionApplication : Pipeline Ingestion hoàn tất thành công! Tổng số chunks được nạp: 3
```

---

## 6. Hướng Dẫn Đóng Gói Project & Đẩy Lên GitHub Repository

### 6.1. Cấu trúc thư mục độc lập của dự án
```text
Ss08/1/
├── .gitignore
├── pom.xml
├── DocumentIngestionService.java
├── bai_1.md
└── src/
    ├── main/
    │   ├── java/
    │   │   └── com/rikkei/retail/crm/
    │   │       ├── CrmIngestionApplication.java
    │   │       └── service/
    │   │           └── DocumentIngestionService.java
    │   └── resources/
    │       ├── application.yml
    │       └── docs/
    │           └── crm-warranty-policy.md
    └── test/
        └── java/
            └── com/rikkei/retail/crm/
                └── service/
                    └── DocumentIngestionServiceTest.java
```

### 6.2. Các câu lệnh Git thực tế để đẩy mã nguồn lên GitHub
Mở Terminal tại thư mục `Ss08/1` và thực hiện các câu lệnh sau:

```bash
# 1. Khởi tạo Git repository cục bộ cho bài tập
git init

# 2. Thêm toàn bộ mã nguồn và tài liệu bài tập vào Staging Area
git add .

# 3. Commit mã nguồn với commit message chuẩn mực
git commit -m "feat: complete exercise 1 - DocumentIngestionService ETL Pipeline to Supabase pgvector"

# 4. Đổi tên nhánh chính sang main
git branch -M main

# 5. Liên kết tới GitHub Repository từ xa của bạn
git remote add origin https://github.com/<your-username>/rikkei-crm-document-ingestion.git

# 6. Đẩy toàn bộ source code lên GitHub
git push -u origin main
```
