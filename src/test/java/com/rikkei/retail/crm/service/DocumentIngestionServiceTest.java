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
