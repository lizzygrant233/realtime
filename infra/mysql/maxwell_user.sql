CREATE DATABASE IF NOT EXISTS maxwell;
CREATE DATABASE IF NOT EXISTS maxwell_ecommerce;

CREATE USER IF NOT EXISTS 'maxwell'@'%' IDENTIFIED BY 'maxwell';
CREATE USER IF NOT EXISTS 'maxwell'@'localhost' IDENTIFIED BY 'maxwell';

GRANT ALL PRIVILEGES ON maxwell.* TO 'maxwell'@'%';
GRANT ALL PRIVILEGES ON maxwell.* TO 'maxwell'@'localhost';
GRANT ALL PRIVILEGES ON maxwell_ecommerce.* TO 'maxwell'@'%';
GRANT ALL PRIVILEGES ON maxwell_ecommerce.* TO 'maxwell'@'localhost';
GRANT SELECT, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'maxwell'@'%';
GRANT SELECT, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'maxwell'@'localhost';

FLUSH PRIVILEGES;
