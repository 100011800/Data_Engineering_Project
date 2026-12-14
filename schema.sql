
CREATE DATABASE IF NOT EXISTS global_recall_db
    CHARACTER SET utf8mb4
    COLLATE utf8mb4_unicode_ci;

USE global_recall_db;

-- 1. Recall authorities / data sources
CREATE TABLE IF NOT EXISTS sources (
    source_id INT AUTO_INCREMENT PRIMARY KEY,
    source_name VARCHAR(100) NOT NULL UNIQUE,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
) ENGINE=InnoDB;

-- 2. Product and origin information
CREATE TABLE IF NOT EXISTS products (
    product_id BIGINT AUTO_INCREMENT PRIMARY KEY,
    product_name VARCHAR(1000),
    product_category VARCHAR(500),
    country_of_origin VARCHAR(150),
    INDEX idx_product_name (product_name(150)),
    INDEX idx_product_category (product_category(150)),
    INDEX idx_country_origin (country_of_origin)
) ENGINE=InnoDB;

-- 3. Brand / manufacturer information
CREATE TABLE IF NOT EXISTS brands (
    brand_id BIGINT AUTO_INCREMENT PRIMARY KEY,
    brand_name VARCHAR(500) NOT NULL,
    UNIQUE KEY uq_brand_name (brand_name(190))
) ENGINE=InnoDB;

-- 4. Main recall notices
CREATE TABLE IF NOT EXISTS recalls (
    record_id CHAR(32) PRIMARY KEY,
    source_id INT NOT NULL,
    product_id BIGINT,
    brand_id BIGINT,
    notice_id VARCHAR(150),
    title TEXT,
    source_url TEXT,
    notice_text MEDIUMTEXT,
    recall_date DATE,
    crawled_at VARCHAR(50),
    media_count INT DEFAULT 0,
    completeness_score DECIMAL(5,2),
    has_media BOOLEAN DEFAULT FALSE,

    CONSTRAINT fk_recall_source
        FOREIGN KEY (source_id) REFERENCES sources(source_id),
    CONSTRAINT fk_recall_product
        FOREIGN KEY (product_id) REFERENCES products(product_id),
    CONSTRAINT fk_recall_brand
        FOREIGN KEY (brand_id) REFERENCES brands(brand_id),

    INDEX idx_recall_date (recall_date),
    INDEX idx_recall_notice (notice_id),
    INDEX idx_recall_completeness (completeness_score)
) ENGINE=InnoDB;

-- 5. Hazard and corrective-action information
CREATE TABLE IF NOT EXISTS hazards (
    hazard_id BIGINT AUTO_INCREMENT PRIMARY KEY,
    record_id CHAR(32) NOT NULL UNIQUE,
    hazard_description TEXT,
    corrective_action TEXT,
    risk_level VARCHAR(100),

    CONSTRAINT fk_hazard_recall
        FOREIGN KEY (record_id) REFERENCES recalls(record_id)
        ON DELETE CASCADE
) ENGINE=InnoDB;

-- 6. Images, PDFs and other recall media
CREATE TABLE IF NOT EXISTS media (
    media_id CHAR(32) PRIMARY KEY,
    record_id CHAR(32) NOT NULL,
    source VARCHAR(100),
    media_url TEXT,
    local_path TEXT,
    media_type VARCHAR(100),
    file_size_bytes BIGINT,

    CONSTRAINT fk_media_recall
        FOREIGN KEY (record_id) REFERENCES recalls(record_id)
        ON DELETE CASCADE,

    INDEX idx_media_record (record_id),
    INDEX idx_media_type (media_type)
) ENGINE=InnoDB;
