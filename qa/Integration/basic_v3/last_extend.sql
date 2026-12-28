drop database test1 CASCADE;
create ts database test1;
CREATE TABLE test1.t1(k_timestamp TIMESTAMP not null, a int, b int) TAGS (tag1 int not null,tag2 int) PRIMARY TAGS (tag1);
insert into test1.t1 values('2024-07-08 07:17:22.988', 1, 2,2,2);
insert into test1.t1 values('2024-07-08 07:17:30.745', 11, 2,21,2);
insert into test1.t1 values('2024-07-08 07:17:34.781', 21, 21,31,2);
insert into test1.t1 values('2024-07-08 07:17:39.178', 31, 21,33,3);
insert into test1.t1 values('2024-07-08 07:17:42.866', 41, 41,43,23);
insert into test1.t1 values('2024-07-09 07:17:42.866', 410, 410,43,230);

select * from test1.t1 order by k_timestamp;
select last(a) from test1.t1 order by 1;
SELECT last(a, '2024-07-08 07:17:42.866'), last(b, '2024-07-08 07:17:42.866') FROM test1.t1 order by 1;
SELECT last(a, '2024-07-08 07:17:41.866'), last(b, '2024-07-07 07:17:42.866') FROM test1.t1 order by 1;
SELECT sum(tag1),count(a),last(a, '2024-07-07 07:17:41.866'), last(b, '2024-07-09 07:17:42.866') FROM test1.t1 order by 1;
SELECT first(a),first(tag2),last(tag1),count(a),last(a, '2024-07-07 07:17:41.866'), last(b, '2024-07-09 07:17:42.866') FROM test1.t1 order by 1;
select last(*) from test1.t1 order by 1;
SELECT first(tag1),last(a,'2024-07-08 07:17:28.247'),first(b),last(b,'2024-07-08 07:17:32.047')  FROM test1.t1 order by 1;
SELECT last(a, '2024-07-08 07:17:42.866'), last(b, '2024-07-08 07:17:42.866') FROM test1.t1 where k_timestamp < '2024-07-08 07:17:39.178' order by 1;

SELECT max(a),max(tag1),count(a),last(a, '2024-07-07 07:17:41.866'), last(b, '2024-07-09 07:17:42.866') FROM test1.t1 order by 1;

select last(a,'2024-07-11 07:17:39.178+00:00'),last(tag1,'2024-07-09 07:17:43.178+00:00'),tag1 from test1.t1 group by tag1 order by tag1;

CREATE TABLE test1.t2(k_timestamp TIMESTAMP not null, a int, b varchar(30)) TAGS (tag1 varchar(30) not null,tag2 int) PRIMARY TAGS (tag1);
insert into test1.t2 values('2024-07-08 07:17:47.718', 1, '2','2',2);
insert into test1.t2 values('2024-07-08 07:17:51.918', 11, '2','21',2);
insert into test1.t2 values('2024-07-08 07:17:58.26', 21, '21','31',2);
insert into test1.t2 values('2024-07-08 07:18:02.775', 31, '21','33',3);
insert into test1.t2 values('2024-07-08 07:18:06.833', 41, '41','43',23);
select * from test1.t2  order by k_timestamp;
select last(*) from test1.t2 order by 1;
SELECT first(tag1),last(a,'2024-07-08 07:18:02.247'),count(tag2),last(tag1),last(tag2,'2024-07-18 07:17:51.047'),count(tag1),last(b,'2024-07-18 07:18:40.047')  FROM test1.t2 order by 1;
SELECT last(a,'2024-07-08 07:18:06.833')  FROM test1.t2 order by 1;
SELECT last(a,'2024-07-08 07:18:02.247'),last(tag1),last(tag2,'2024-07-18 07:17:51.047'),count(tag1)  FROM test1.t2 order by 1;
use defaultdb;
drop database test1 CASCADE;

DROP DATABASE test_select_last_add cascade;
CREATE ts DATABASE test_select_last_add;
-----------建表t1
CREATE TABLE test_select_last_add.t1(
                k_timestamp TIMESTAMPTZ NOT NULL,
                id INT NOT NULL,
                e1 INT2,
                e2 INT,
                e3 INT8,
                e4 FLOAT4,
                e5 FLOAT8,
                e6 BOOL,
                e7 TIMESTAMPTZ,
                e8 CHAR(1023),
                e9 NCHAR(255),
                e10 VARCHAR(4096),
                e11 CHAR,
                e12 CHAR(255),
                e13 NCHAR,
                e14 NVARCHAR(4096),
                e15 VARCHAR(1023), 
                e16 NVARCHAR(200),
                e17 NCHAR(255),
                e18 CHAR(200),           
                e19 VARBYTES,
                e20 VARBYTES(60),
                e21 VARCHAR,
                e22 NVARCHAR) 
ATTRIBUTES (
            code1 INT2 NOT NULL,code2 INT,code3 INT8,
            code4 FLOAT4 ,code5 FLOAT8,
            code6 BOOL,
            code7 VARCHAR,code8 VARCHAR(128) NOT NULL,
            code9 VARBYTES,code10 VARBYTES(60),
            code11 VARCHAR,code12 VARCHAR(60),
            code13 CHAR(2),code14 CHAR(1023) NOT NULL,
            code15 NCHAR,code16 NCHAR(254) NOT NULL) 
PRIMARY TAGS(code1,code14,code8,code16);
INSERT INTO test_select_last_add.t1 VALUES(0,1,0,0,0,0,0,true,0,'','','','','','','','','','','','','','','',0,0,0,0,0,false,'','','','','','','','','','');
INSERT INTO test_select_last_add.t1 VALUES(1,2,0,0,0,0,0,true,999999,' ',' ',' ',' ',' ',' ',' ',' ',' ',' ',' ',' ',' ',' ',' ',0,0,0,0,0,TRUE,' ',' ',' ',' ',' ',' ',' ',' ',' ',' ');
SELECT   last(code1,'0000-01-01 00:00:00')  LE FROM test_select_last_add.t1 order by 1;
INSERT INTO test_select_last_add.t1 VALUES(-62167219200000,0,0,0,0,0,0,true,0,'','','','','','','','','','','','','','','',0,0,0,0,0,false,'','','','','','','','','','');
SELECT   last(code1,'0000-01-01 00:00:00')  LE FROM test_select_last_add.t1 order by 1;
DROP DATABASE test_select_last_add cascade;


use defaultdb;
drop database test_last_extend_extra cascade;
create ts database test_last_extend_extra;
use test_last_extend_extra;

CREATE TABLE t1(
    k_timestamp TIMESTAMPTZ(3) NOT NULL,
    a INT,
    b VARCHAR(20),
    c TIMESTAMPTZ(3),
    d TIMESTAMP(3),
    e BIGINT,
    f FLOAT8,
    g BOOL,
    h VARBYTES(20)
) TAGS (tag1 INT NOT NULL, tag2 VARCHAR(10)) PRIMARY TAGS (tag1);

insert into t1 values('2024-01-01 00:00:03.000', 3, 'v3', '2024-01-01 00:03:00.000', '2024-01-01 00:03:00.000', 300, 3.5, true, 'cc', 1, 'a');
insert into t1 values('2024-01-01 00:00:01.000', 1, 'v1', '2024-01-01 00:01:00.000', '2024-01-01 00:01:00.000', 100, 1.5, true, 'aa', 1, 'a');
insert into t1 values('2024-01-01 00:00:04.000', 4, 'v4', '2024-01-01 00:04:00.000', '2024-01-01 00:04:00.000', 400, 4.5, false, 'dd', 1, 'a');
insert into t1 values('2024-01-01 00:00:02.000', 2, 'v2', '2024-01-01 00:02:00.000', '2024-01-01 00:02:00.000', 200, 2.5, false, 'bb', 1, 'a');
insert into t1 values('2024-01-01 00:00:05.000', NULL, 'v5', '2024-01-01 00:05:00.000', '2024-01-01 00:05:00.000', NULL, NULL, NULL, NULL, 1, 'a');
insert into t1 values('2024-01-01 00:00:06.000', 30, 'w3', '2024-01-01 01:06:00.000', '2024-01-01 01:06:00.000', 3000, 30.5, true, 'gg', 2, 'b');
insert into t1 values('2024-01-01 00:00:01.500', 10, 'w1', '2024-01-01 01:01:00.000', '2024-01-01 01:01:00.000', 1000, 10.5, true, 'ee', 2, 'b');
insert into t1 values('2024-01-01 00:00:03.500', 20, 'w2', '2024-01-01 01:03:00.000', '2024-01-01 01:03:00.000', 2000, 20.5, false, 'ff', 2, 'b');
insert into t1 values('2024-01-01 00:00:02.500', 100, 'z1', '2024-01-01 02:02:00.000', '2024-01-01 02:02:00.000', 5000, 50.5, false, 'hh', 3, 'c');
insert into t1 values('2024-01-01 00:00:04.200', 7, 'y4', '2024-01-01 02:04:00.000', '2024-01-01 02:04:00.000', 700, 7.5, true, 'yy', 4, 'd');
insert into t1 values('2024-01-01 00:00:02.200', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 4, 'd');
select * from t1 order by tag1, k_timestamp;

-- basic last/first and cutoff time semantics
select last(a), first(a), lastts(a), firstts(a) from t1 order by 1;
select last(a, '2024-01-01 00:00:00.000'), last(b, '2024-01-01 00:00:00.000') from t1 order by 1;
select last(a, '2024-01-01 00:00:01.000') from t1 order by 1;
select last(a, '2024-01-01 00:00:03.000'), last(b, '2024-01-01 00:00:03.000'), last(c, '2024-01-01 00:00:03.000') from t1 order by 1;
select last(a, '2024-01-01 00:00:04.500'), last(e, '2024-01-01 00:00:04.500') from t1 order by 1;
select last(a, '2024-01-01 00:00:05.000'), last(b, '2024-01-01 00:00:05.000') from t1 order by 1;
select last(a, '2024-01-01 00:00:06.000'), last(e, '2024-01-01 00:00:06.000') from t1 order by 1;
select last(a, '2024-01-01 00:10:00.000'), last(h, '2024-01-01 00:10:00.000') from t1 order by 1;
select last(*, '2024-01-01 00:00:03.000') from t1 order by 1;
select last(a, '2024-01-01 00:00:03.000'::timestamptz), last(b, CAST('2024-01-01 00:00:04.000' AS TIMESTAMPTZ)) from t1 order by 1;
select last(a, '2970-01-01 00:00:00+00') from t1 order by 1;
select last(a, '2970-01-01 00:00:01+00') from t1 order by 1;

-- timestamp column as the second parameter and first/lastts family
select first(a), first(b), first(c), first(e), first(g), first(h) from t1 order by 1;
select first(a, c), last(a, c), lastts(a, c), firstts(a, c) from t1 order by 1;
select last(a, c - 1s), last(b, c - 1s) from t1 order by 1;
select last(*, c) from t1 order by 1;
select first(*, c) from t1 order by 1;
select lastts(*, c), firstts(*, c) from t1 order by 1;
select last(a, c), last(e, c), last(g, c), last(h, c) from t1 where tag1 = 1 order by 1;
select lastts(a), firstts(a), last_row(a), first_row(a) from t1 order by 1;
select lastts(a, c), firstts(a, c), last_row(a, c), first_row(a, c) from t1 order by 1;
select last_row(a, '2024-01-01 00:00:03.000'), first_row(a, '2024-01-01 00:00:03.000') from t1 order by 1;
select lastts(a, '2024-01-01 00:00:03.000') from t1 order by 1;
select firstts(a, '2024-01-01 00:00:03.000') from t1 order by 1;

-- other types and aggregate combinations
select last(d), first(d), last(f), first(f), last(g), first(g), last(h), first(h) from t1 order by 1;
select count(a), sum(a), min(a), max(a), avg(a), last(a), first(a) from t1 order by 1;
select count(e), sum(e), min(e), max(e), last(e, '2024-01-01 00:00:06.000'), first(e, c) from t1 order by 1;
select last(tag1, '2024-01-01 00:00:03.000'), last(tag2, '2024-01-01 00:00:03.000') from t1 order by 1;

-- group by, having, filter and time_bucket
select tag1, last(a, '2024-01-01 00:00:03.000'), last(b, '2024-01-01 00:00:03.000'), first(a), count(*) from t1 group by tag1 order by tag1;
select tag1, last(a, '2024-01-01 00:00:03.000'), first(a, c), last(c, c) from t1 group by tag1 order by tag1;
select tag1, last(a, c), last(b, c), lastts(a, c) from t1 group by tag1 order by tag1;
select tag1, last(a, '2024-01-01 00:00:05.000'), first(b) from t1 group by tag1 having last(a, '2024-01-01 00:00:05.000') >= 3 order by tag1;
select tag1, tag2, last(a, '2024-01-01 00:00:06.000') from t1 group by tag1, tag2 order by tag1, tag2;
select time_bucket(k_timestamp, '2s') bucket, last(a, c), first(a, c) from t1 group by bucket order by bucket;
select last(a) from t1 where tag1 = 1 order by 1;
select last(a, c) from t1 where tag1 = 2 and k_timestamp <= '2024-01-01 00:00:05.000' order by 1;
select last(a, '2024-01-01 00:00:03.000') from t1 where tag1 = 4 order by 1;
select last(a, '2024-01-01 00:00:04.200') from t1 where tag1 = 4 order by 1;

-- empty result and null value
select last(a) from t1 where k_timestamp > '2030-01-01 00:00:00' order by 1;
select last(a, '2024-01-01 00:00:06.000') from t1 where k_timestamp > '2030-01-01 00:00:00' order by 1;
select count(*), last(a, '2024-01-01 00:00:06.000') from t1 where 1 = 0 order by 1;
select last(a, '2024-01-01 00:00:05.000') from t1 where a is null order by 1;

-- nanosecond timestamp precision
CREATE TABLE t_ns(
    k_timestamp TIMESTAMPTZ(9) NOT NULL,
    a INT,
    c TIMESTAMPTZ(9)
) TAGS (tag1 INT NOT NULL) PRIMARY TAGS (tag1);
insert into t_ns values('2024-01-01 00:00:00.123456789', 1, '2024-01-01 00:00:10.111111111', 1);
insert into t_ns values('2024-01-01 00:00:01.987654321', 2, '2024-01-01 00:00:11.222222222', 1);
insert into t_ns values('2024-01-01 00:00:02.000000001', 3, '2024-01-01 00:00:12.333333333', 1);
select * from t_ns order by k_timestamp;
select last(a), last(a, '2024-01-01 00:00:01.000000000'), last(a, '2024-01-01 00:00:01.987654321') from t_ns order by 1;
select last(a, c), lastts(a, c), first(a, c) from t_ns order by 1;
select last(a, '2262-01-01 00:00:00+00') from t_ns order by 1;
select last(a, '2262-01-01 00:00:01+00') from t_ns order by 1;

-- invalid second parameter and argument count
select last(a, 123) from t1 order by 1;
select last(a, 'abc') from t1 order by 1;
select last(a, '2024-01-01 00:00:03.000') from t1 where tag1 = 1 and k_timestamp between '2024-01-01 00:00:02.000' and '2024-01-01 00:00:04.000' order by 1;
select last(a) from t1 where tag1 = 4 and k_timestamp between '2024-01-01 00:00:02.000' and '2024-01-01 00:00:03.000' order by 1;
select last(e, e) from t1 order by 1;
select last(a, d) from t1 order by 1;

-- subquery and CTE
select last(x, y) from (select a as x, c as y from t1) s order by 1;
with cte as (select a, c from t1 where tag1 <= 2) select last(a, c), first(a, c) from cte order by 1;

-- relational table
use defaultdb;
drop database test_last_extend_rel cascade;
create database test_last_extend_rel;
use test_last_extend_rel;
create table rt(a int, ts timestamptz);
insert into rt values (1, '2024-01-01 00:00:01'), (2, '2024-01-01 00:00:02'), (3, '2024-01-01 00:00:03');
select last(a, '2024-01-01 00:00:02') from rt order by 1;
select first(a, '2024-01-01 00:00:02') from rt order by 1;

use defaultdb;
drop database test_last_extend_rel cascade;
drop database test_last_extend_extra cascade;
