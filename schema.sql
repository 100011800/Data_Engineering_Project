CREATE DATABASE IF NOT EXISTS diga_crawl_db
  CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
USE diga_crawl_db;

CREATE TABLE IF NOT EXISTS website (
  website_id INT AUTO_INCREMENT PRIMARY KEY,
  name VARCHAR(200) NOT NULL,
  domain VARCHAR(255) NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS crawl_run (
  run_id VARCHAR(32) PRIMARY KEY,
  started_at VARCHAR(40),
  completed_at VARCHAR(40),
  pages_visited INT DEFAULT 0,
  links_discovered INT DEFAULT 0,
  media_downloaded INT DEFAULT 0,
  app_structured_records INT DEFAULT 0,
  status VARCHAR(30)
);

CREATE TABLE IF NOT EXISTS crawled_page (
  page_id BIGINT AUTO_INCREMENT PRIMARY KEY,
  page_key CHAR(32) NOT NULL UNIQUE,
  run_id VARCHAR(32) NOT NULL,
  website VARCHAR(200),
  website_domain VARCHAR(255) NOT NULL,
  url TEXT NOT NULL,
  parent_url TEXT,
  depth INT,
  status_code INT,
  title TEXT,
  description TEXT,
  h1 TEXT,
  canonical_url TEXT,
  page_text MEDIUMTEXT,
  page_type VARCHAR(30),
  crawled_at VARCHAR(40),
  INDEX idx_page_domain (website_domain),
  INDEX idx_page_run (run_id)
);

CREATE TABLE IF NOT EXISTS page_link (
  link_id BIGINT AUTO_INCREMENT PRIMARY KEY,
  link_key CHAR(32) NOT NULL UNIQUE,
  run_id VARCHAR(32) NOT NULL,
  source_url TEXT NOT NULL,
  target_url TEXT NOT NULL,
  anchor_text TEXT,
  is_internal TINYINT(1)
);

CREATE TABLE IF NOT EXISTS media_asset (
  media_id CHAR(32) PRIMARY KEY,
  run_id VARCHAR(32) NOT NULL,
  page_url TEXT NOT NULL,
  media_url TEXT NOT NULL,
  local_path TEXT,
  hdfs_path VARCHAR(500),
  media_type VARCHAR(100),
  file_size_bytes BIGINT
);

CREATE TABLE IF NOT EXISTS app_listing (
  app_key CHAR(32) PRIMARY KEY,
  page_url TEXT NOT NULL,
  website_domain VARCHAR(255),
  app_name VARCHAR(500),
  category VARCHAR(255),
  developer VARCHAR(500),
  rating VARCHAR(30),
  rating_count VARCHAR(30),
  price VARCHAR(30),
  currency VARCHAR(10),
  app_url TEXT
);
