package com.rikkei.retail.crm;

import com.rikkei.retail.crm.service.DocumentIngestionService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.core.io.ClassPathResource;
import org.springframework.core.io.Resource;

/**
 * Lớp khởi chạy ứng dụng Spring Boot - Rikkei CRM Document Ingestion Pipeline.
 */
@SpringBootApplication
public class CrmIngestionApplication {

    private static final Logger log = LoggerFactory.getLogger(CrmIngestionApplication.class);

    public static void main(String[] args) {
        SpringApplication.run(CrmIngestionApplication.class, args);
    }

    /**
     * Tùy chọn: Tự động chạy thử nghiệm nạp tài liệu mẫu vào Supabase pgvector khi ứng dụng khởi động.
     */
    @Bean
    public CommandLineRunner runner(DocumentIngestionService ingestionService) {
        return args -> {
            log.info("Khởi động CommandLineRunner kiểm thử ETL Pipeline nạp tài liệu...");
            try {
                Resource resource = new ClassPathResource("docs/crm-warranty-policy.md");
                if (resource.exists()) {
                    int totalChunks = ingestionService.ingest(resource, "WARRANTY_AND_RETURN");
                    log.info("Pipeline Ingestion hoàn tất thành công! Tổng số chunks được nạp: {}", totalChunks);
                } else {
                    log.warn("Không tìm thấy file tài liệu mẫu: docs/crm-warranty-policy.md");
                }
            } catch (Exception e) {
                log.error("Có lỗi xảy ra trong quá trình nạp tài liệu tự động: {}", e.getMessage(), e);
            }
        };
    }
}
