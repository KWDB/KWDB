drop database if exists test_select_last cascade;

create ts database test_select_last;

create table test_select_last.tb(k_timestamp timestamptz not null,e1 timestamptz,e2 int2,e3 int,e4 int8,e5 float4,e6 float8,e7 bool,e8 char,e9 char(100),e10 nchar,e11 nchar(255),e12 varchar,e13 varchar(254),e14 varchar(4096),e15 nvarchar,e16 nvarchar(255),e17 nvarchar(4096),e18 varbytes,e19 varbytes(100),e20 varbytes,e21 varbytes(254),e22 varbytes(4096)) tags (t1 int2 not null,t2 int,t3 int8,t4 bool not null,t5 float4,t6 float8,t7 char,t8 char(100) not null,t9 nchar,t10 nchar(254),t11 varchar,t12 varchar(128) not null,t13 varbytes,t14 varbytes(100),t15 varbytes,t16 varbytes(255)) primary tags(t1,t4,t8,t12);



insert into test_select_last.tb values ('2020-11-06 17:10:23','1970-01-01 08:00:00',700,7000,70000,700000.707,7000000.1010101,true,null,null,null,null,null,null,null,null,null,null,null,null,null,null,null,1,null,7000,false,70.7077,700.5675675,'a','test测试！！！@TEST1','e','\a',null,'vvvaa64_1','b','test测试1023_1','vwwws测试_1','aaabbb');

insert into test_select_last.tb values ('2020-11-06 17:10:55.123','2019-12-06 18:10:23',100,3000,40000,600000.60612,4000000.4040404,false,' ',' ',' ',' ',' ',' ',' ',null,'','','','','','',null,-32768,-2147483648,-9223372036854775808,false,-922.123,100.111111,'b','test测试！！！@TEST1 ','','test测试！TEST1xaa','\0test查询  @TEST1\0','e','y','test@@测试！1023_1','vwwws测试_1','cccddde');

insert into test_select_last.tb values ('2022-05-01 12:10:25','2020-05-01 20:30:00',500,5000,50000,-500000.505,-5000000.505055,true,'h', 'ar2  ', 'c', 'r255测试2()*&^%{}','\\\\', 'v255测试1cdf~#   ', 'lengthis4096  测试%&!','ar-1', 'ar255()*&^%{}  ','6_1测试1&^%{} ','y', 's1023_1','ytes_2', null,b'\xcc\xcc\xdd\xdd',4,400,4000,false,50.555,500.578578,'d','\\test测试！！！@TEST1','e','test测试！T  EST1xaa','查询查询 ','\\','e','es1023_2','s_ 4','ww4096_2');

insert into test_select_last.tb values ('2022-05-01 12:10:23.456','2020-05-01 17:00:00',500,5000,60000,500000.505555,5000000.505055,false,'c','test测试！！！@TEST1 ','n','类型测试1()*  ','testTest  ','e','40964096 ','@TEST1  ','abc255测试1()*&^%{}','deg4096测试1(','b','查询1023_2','tes_测试1',b'\xaa\xbb\xcc',b'\xaa\xaa\xbb\xbb',32767,2147483647,9223372036854775807,true,922.123,500.578578,'','     ',' ','abc','\0test查询！！！@TEST1\0','64_3','t','es1023_2','f','tes4096_2');

insert into test_select_last.tb values ('2022-05-01 12:10:31.22','2020-05-01 22:30:11',500,5000,50000,-500000.505,-5000000.505055,true,'h', 'ar2  ', 'c', 'r255测试2()*&^%{}','\\', 'v2551cdf~#   ', '  测试%&!','ar-1', 'ar255()*&^%{}  ','6_1测试1&^%{} ','y', 's1023_1','ytes_2', null,b'\xcc\xcc\xdd\xdd',4,300,300,false,60.666,600.678,'','\\test测试！！！@TEST1',' ','test测试！T  EST1xaa','查询查询 ','\\','','    ','','  ');

insert into test_select_last.tb values ('2023-05-10 09:08:19.22','2021-05-10 09:04:18.223',600,6000,60000,600000.666,666660.101011,true,'r', 'a r3', 'a', 'r255测试1(){}','varchar  中文1', null, 'hof4096查询test%%&!   ',null, 'ar255{}', 'ar4096测试1%{}','e','es1023_0', null, b'\xbb\xee\xff', null,5,null,6000,true,60.6066,600.123455,'a','test测试！！！@TEST1','e','a',null,'测试测试 ','b','test测试10_1','vwwws中文_1',null);

insert into test_select_last.tb values ('2023-05-10 09:15:15.783','2021-06-10 06:04:15.183',500,5000,60000,500000.505555,5000000.505055,false,'c','test测试！！！@TEST1 ','n','类型测试1()*  ',null,null,'测试测试 ','@TEST1  ','abc255测试1()*&^%{}','deg4096测试1(','b','查询1023_2','tes_测试1',b'\xaa\xaa\xaa',b'\xbb\xcc\xbb\xbb',7,200,2000,true,-10.123,500.578578,'c','test测试！！！@TEST1  ','g','abc','\0test查询！！！@TEST1\0','64_3','t','es1023_2','f','tes4096_2');

insert into test_select_last.tb values ('2023-05-10 09:08:18.223','2021-06-01 10:00:00',100,3000,40000,600000.60612,4000000.4040404,false,'r', '\a r3', 'a', 'r255测试1{}','varchar  中文1', null, 'hof4096查询test%&!   ',null, 'ar255{}', 'ar96测试1%{}','e','es1023_0', null, b'\xcc\xee\xdd', null,6,100,1000,false,-10.123,100.111111,'b','\\TEST1 ','f','测试！TEST1xaa','5555 5','  bdbd','y','test@测试！10_1','vwwws_1','cddde');



select * from (select time_bucket(k_timestamp, '10s') as tb,last(t15) as lastVal,last(t16) from test_select_last.tb group by tb,k_timestamp) order by tb,lastVal;

select * from (select time_bucket(k_timestamp, '10s') as tb,last(t15) as lastVal,first(t16) from test_select_last.tb group by tb,k_timestamp) order by tb,lastVal;

select * from (select time_bucket(k_timestamp, '10s') as tb,last_row(t15) as lastrowVal,last_row(t16) from test_select_last.tb group by tb,k_timestamp) order by tb,lastrowVal;

drop database test_select_last cascade;

-- fix ent issues 1532
CREATE TS DATABASE tsdb3;
CREATE TABLE tsdb3.t_min (
                            ts TIMESTAMP NOT NULL,
                            v BIGINT
) TAGS (
pk VARCHAR(50) NOT NULL
) PRIMARY TAGS (pk);
SELECT last(v, '2970-01-01 00:00:00'), last(v, ts) FROM tsdb3.t_min GROUP BY pk;
insert into tsdb3.t_min values ('2000-1-1 00:00:00', 60, 'abcd');
SELECT last(v, '2970-01-01 00:00:00'), last(v, ts) FROM tsdb3.t_min GROUP BY pk;
drop database tsdb3 cascade;

-- bug ZDP-45346
drop database if exists test_timebucket_gapfill_ns cascade;
create ts database test_timebucket_gapfill_ns;
create table test_timebucket_gapfill_ns.tb2(k_timestamp timestamptz not null,e1 timestamp,e2 int2,e3 int,e4 int8,e5 float4,e6 float8,e7 bool,e8 char,e9 char(100),e10 nchar,e11 nchar(255),e12 varchar,e13 varchar(254),e14 varchar(4096),e15 nvarchar,e16 nvarchar(255),e17 nvarchar(4096),e18 varbytes,e19 varbytes(100),e20 varbytes,e21 varbytes(254),e22 varbytes(4096),e23 timestamp(6),e24 timestamp(9),e25 timestamptz(6),e26 timestamptz(9)) tags (t1 int2,t2 int not null,t3 int8,t4 bool,t5 float4,t6 float8,t7 char not null,t8 char(100),t9 nchar not null,t10 nchar(254) not null,t11 varchar,t12 varchar(128),t13 varbytes,t14 varbytes(100),t15 varbytes,t16 varbytes(255)) primary tags(t2,t7,t9,t10);
insert into test_timebucket_gapfill_ns.tb2 values('2024-02-09 16:16:58.22522','2021-06-10 09:04:18.223',600,6000,60000,600000.666,666660.101011,true,'r', 'a r3', 'a', 'r255测试1(){}','中文  中文', null, 'hof4096查询test%%&!   ',null, 'ar255{}', 'ar4096测试1%{}','e','es1023_0', null, b'\xbb\xee\xff', null,'2011-03-06 03:06:06.0654432','2023-05-05 05:05:05.0550005555','2022-09-21 20:20:17.14566666','2029-09-30 09:30:32.268688888',5,600,6000,false,60.6066,600.123455,'a','test测试！！！@TEST1','e','\a',null,'chch4_1','b','test测试10_1','vwwws中文_1',null);
insert into test_timebucket_gapfill_ns.tb2 values('2024-02-10 04:18:19.2232','2021-06-10 10:00:00.1192',100,3000,40000,600000.60612,4000000.4040404,false,'r', '\a r3', 'a', 'r255测试1{}','varchar  中文1', null, 'hof4096查询test%&!   ',null, 'ar255{}', 'ar96测试1%{}','e','es1023_0', null, b'\xcc\xee\xdd', null,'2015-01-21 01:21:21.2232331','2050-10-15 10:25:25.257309656','2051-10-10 10:10:11.84598761','2228-06-06 11:01:12.2683567',6,100,1000,true,-10.123,100.111111,'b','\TEST1 ','f','测试！TEST1xaa','test查询  @TEST1\0','bd64_1','y','test@测试！10_1','vwwws_1','cddde');
select time_bucket_gapfill(e1, '1000000secs') as tb,interpolate(avg(t1),'prev'),interpolate(last_row(t2),'next'),interpolate(count(t1),prev) from test_timebucket_gapfill_ns.tb2 where t1 in(null,5,6) group by tb,t1,t2,t3 having t2 + t3 < 2000 order by tb,t1,t2,t3;

select time_bucket_gapfill(e1, '1000000secs') as tb, interpolate(last(t2),'next') from test_timebucket_gapfill_ns.tb2 group by tb;

select time_bucket_gapfill(timestamp'2020-01-01', '1000000secs') as tb, interpolate(last(t2),'next') from test_timebucket_gapfill_ns.tb2 group by tb;

select time_bucket_gapfill(k_timestamp, '1000000secs') as tb, interpolate(last(t2),'next') from test_timebucket_gapfill_ns.tb2 group by tb;

drop database test_timebucket_gapfill_ns cascade;

