-- Local development bootstrap: one logical PostgreSQL database per owning service.
-- In production each database lives on an isolated instance/role with separate credentials.
CREATE DATABASE user_db;
CREATE DATABASE movie_db;
CREATE DATABASE theatre_db;
CREATE DATABASE show_db;
CREATE DATABASE inventory_db;
CREATE DATABASE booking_db;
CREATE DATABASE payment_db;
CREATE DATABASE notification_db;
