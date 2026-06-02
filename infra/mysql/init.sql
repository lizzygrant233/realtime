CREATE DATABASE IF NOT EXISTS ecommerce;
USE ecommerce;

CREATE TABLE IF NOT EXISTS user_info (
    user_id BIGINT PRIMARY KEY,
    gender VARCHAR(8) NOT NULL,
    age_range VARCHAR(16) NOT NULL,
    member_level VARCHAR(16) NOT NULL,
    province VARCHAR(32) NOT NULL,
    register_time DATETIME NOT NULL,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS category_info (
    category_id BIGINT PRIMARY KEY,
    category_level1 VARCHAR(64) NOT NULL,
    category_level2 VARCHAR(64) NOT NULL,
    category_level3 VARCHAR(64) NOT NULL,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS sku_info (
    sku_id BIGINT PRIMARY KEY,
    sku_name VARCHAR(128) NOT NULL,
    category_id BIGINT NOT NULL,
    brand VARCHAR(64) NOT NULL,
    price DECIMAL(12,2) NOT NULL,
    is_promo TINYINT NOT NULL DEFAULT 0,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS order_info (
    order_id BIGINT PRIMARY KEY,
    user_id BIGINT NOT NULL,
    order_amount DECIMAL(12,2) NOT NULL,
    order_status VARCHAR(24) NOT NULL,
    channel VARCHAR(32) NOT NULL,
    province VARCHAR(32) NOT NULL,
    create_time DATETIME NOT NULL,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS order_detail (
    detail_id BIGINT PRIMARY KEY,
    order_id BIGINT NOT NULL,
    sku_id BIGINT NOT NULL,
    sku_num INT NOT NULL,
    split_amount DECIMAL(12,2) NOT NULL,
    create_time DATETIME NOT NULL
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS payment_info (
    payment_id BIGINT PRIMARY KEY,
    order_id BIGINT NOT NULL,
    user_id BIGINT NOT NULL,
    payment_amount DECIMAL(12,2) NOT NULL,
    payment_channel VARCHAR(32) NOT NULL,
    payment_status VARCHAR(24) NOT NULL,
    create_time DATETIME NOT NULL,
    callback_time DATETIME NULL,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS coupon_use (
    coupon_use_id BIGINT PRIMARY KEY,
    coupon_id BIGINT NOT NULL,
    user_id BIGINT NOT NULL,
    order_id BIGINT,
    discount_amount DECIMAL(12,2) NOT NULL,
    use_status VARCHAR(24) NOT NULL,
    get_time DATETIME NOT NULL,
    used_time DATETIME NULL
) ENGINE=InnoDB;

INSERT INTO category_info VALUES
(101, 'Digital', 'Mobile', 'Smart Phone', NOW()),
(102, 'Digital', 'Computer', 'Laptop', NOW()),
(201, 'Fashion', 'Women', 'Dress', NOW()),
(202, 'Fashion', 'Sports', 'Running Shoes', NOW()),
(301, 'Food', 'Snacks', 'Nut Gift Box', NOW()),
(302, 'Food', 'Dairy', 'Fresh Milk', NOW())
ON DUPLICATE KEY UPDATE category_level1 = VALUES(category_level1);

INSERT INTO sku_info VALUES
(1001, 'Nebula Pro Phone', 101, 'NovaTech', 3999.00, 1, NOW()),
(1002, 'LightBook 14 Laptop', 102, 'WorkMate', 5299.00, 0, NOW()),
(2001, 'Urban Floral Dress', 201, 'UrbanLite', 239.00, 0, NOW()),
(2002, 'Storm Runner Shoes', 202, 'RunFast', 499.00, 1, NOW()),
(3001, 'Daily Nuts Family Pack', 301, 'NutPlus', 89.00, 1, NOW()),
(3002, 'Fresh Milk 12 Pack', 302, 'FreshDay', 69.00, 0, NOW())
ON DUPLICATE KEY UPDATE sku_name = VALUES(sku_name);

INSERT INTO user_info VALUES
(1, 'F', '18-24', 'gold', 'Guangdong', NOW() - INTERVAL 120 DAY, NOW()),
(2, 'M', '25-34', 'silver', 'Zhejiang', NOW() - INTERVAL 90 DAY, NOW()),
(3, 'F', '25-34', 'diamond', 'Shanghai', NOW() - INTERVAL 240 DAY, NOW()),
(4, 'M', '35-44', 'bronze', 'Beijing', NOW() - INTERVAL 30 DAY, NOW()),
(5, 'F', '18-24', 'silver', 'Sichuan', NOW() - INTERVAL 20 DAY, NOW())
ON DUPLICATE KEY UPDATE member_level = VALUES(member_level);
