CREATE DATABASE IF NOT EXISTS rel_app;
USE rel_app;
CREATE TABLE IF NOT EXISTS device_info (
device_id INT PRIMARY KEY,
device_name VARCHAR(50),
workshop VARCHAR(30),
install_date DATE
);
INSERT INTO device_info VALUES
(1,'注塑机A','一号车间','2023-01-10'),
(2,'空压机B','二号车间','2023-02-15'),
(3,'传送带C','一号车间','2023-03-20'),
(4,'冷却塔D','三号车间','2023-04-01');

-- 2) 时序数据库 + 传感器读数表（device_id 为主标签 TAG）
CREATE TS DATABASE IF NOT EXISTS ts_app;
CREATE TABLE IF NOT EXISTS ts_app.sensor_data (
k_time TIMESTAMPTZ NOT NULL, -- 时间戳列
temperature FLOAT, -- 指标列
pressure FLOAT,
runtime FLOAT
) TAGS (device_id INT NOT NULL) PRIMARY TAGS(device_id);

-- 3) 时序数据（标签列 device_id 写在 VALUES 末尾）
-- device_id=1,2,3 与台账匹配；device_id=4 仅在台账无读数；device_id=9 仅有读数无台账
INSERT INTO ts_app.sensor_data VALUES
('2024-08-01 08:00:00+08', 60.5, 0.80, 12.0, 1),
('2024-08-01 08:10:00+08', 63.2, 0.90, 12.5, 1),
('2024-08-01 08:20:00+08', 71.0, 1.10, 13.0, 1),
('2024-08-01 09:00:00+08', 58.8, 0.70, 11.0, 1),
('2024-08-01 08:00:00+08', 45.1, 0.60, 8.0, 2),
('2024-08-01 09:00:00+08', 52.3, 0.75, 9.0, 2),
('2024-08-01 08:00:00+08', 88.8, 1.50, 20.0, 3),
('2024-08-01 09:00:00+08', 90.2, 1.60, 21.0, 3),
('2024-08-01 10:00:00+08', 85.0, 1.40, 19.5, 3),
('2024-08-01 08:30:00+08', 77.7, 1.20, 15.0, 9);


SELECT t.workshop, avg(t.avg_temp) AS workshop_avg
FROM (
SELECT s.device_id, d.workshop, avg(s.temperature) AS avg_temp
FROM ts_app.sensor_data s
JOIN rel_app.device_info d ON s.device_id=d.device_id
GROUP BY s.device_id, d.workshop
) t
GROUP BY t.workshop ORDER BY t.workshop;

drop database rel_app cascade;
drop database ts_app cascade;
