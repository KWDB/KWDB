USE defaultdb;DROP DATABASE IF EXISTS test_to_char CASCADE;
CREATE TS DATABASE test_to_char;
CREATE TABLE test_to_char.t1(
    k_timestamp TIMESTAMPTZ NOT NULL,
    id INT NOT NULL,
    e1 INT2,
    e2 INT,
    e3 INT8,
    e4 FLOAT4,
    e5 FLOAT8,
    e6 BOOL,
    e7 TIMESTAMP,
    e8 TIMESTAMP(6),
    e9 TIMESTAMP(9),
    e10 TIMESTAMPTZ(6),
    e11 TIMESTAMPTZ(9),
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
    e22 NVARCHAR
) ATTRIBUTES (
    code1 INT2 NOT NULL,
    code2 INT,
    code3 INT8,
    code4 FLOAT4,
    code5 FLOAT8,
    code6 BOOL,
    code7 VARCHAR,
    code8 VARCHAR(128) NOT NULL,
    code9 VARBYTES,
    code10 VARBYTES(60),
    code11 VARCHAR,
    code12 VARCHAR(60),
    code13 CHAR(2),
    code14 CHAR(1023) NOT NULL,
    code15 NCHAR,
    code16 NCHAR(254) NOT NULL
) PRIMARY TAGS(code1, code14, code8, code16);
INSERT INTO test_to_char.t1 VALUES(0,1,0,0,0,0,0,true,0,'1970-01-01 00:00:00.123456','1970-01-01 00:00:00.123456789','1970-01-01 08:00:00.123456+08','1970-01-01 08:00:00.123456789+08','1970-01-01','','','','','','','','','','',0,0,0,0,0,false,'','','','','','','','','','');
INSERT INTO test_to_char.t1 VALUES(1,2,0,0,0,0,0,true,999999,'1970-01-01 00:16:39.123456','1970-01-01 00:16:39.123456789','1970-01-01 08:16:39.123456+08','1970-01-01 08:16:39.123456789+08','1970-01-01',' ',' ','          ','          ','          ',' ',' ','          ','          ','          ',0,0,0,0,0,TRUE,'          ',' ',' ','          ','          ','          ','  ','          ',' ','          ');
INSERT INTO test_to_char.t1 VALUES('1976-10-20 12:00:12.123',3,10001,10000001,100000000001,-1047200.00312001,-1109810.113011921,true,'2021-3-1 12:00:00.909','2021-03-01 12:00:00.123456','2021-03-01 12:00:00.123456789','2021-03-01 20:00:00.123456+08','2021-03-01 20:00:00.123456789+08','2021-03-01','中','test数据库语法查询测试！！！@TEST3-14','test数据库语法查询测试！！！@TEST3-15','test数据库语法查询测试！TEST3-16xaa','test数据库语法查询测试！！！@TEST3-17','test数据库语法查询测试！！！@TEST3-18',b'\xca','test数据库语法查询测试！！！@TEST3-20','test数据库语法查询测试！！！@TEST3-21','test数据库语法查询测试！！！@TEST3-22',-10001,10000001,-100000000001,1047200.00312001,-1109810.113011921,false,'test数据库语法查询测试！！！@TEST3-7','test数据库语法查询测试！！！@TEST3-8',b'\xaa','test数据库语法查询测试！！！@TEST3-10','test数据库语法查询测试！！！@TEST3-11','test数据库语法查询测试！！！@TEST3-12','t3','test数据库语法查询测试！！！@TEST3-14','中','test数据库语法查询测试！！！@TEST3-16');
INSERT INTO test_to_char.t1 VALUES('1979-2-28 11:59:01.999',4,20002,20000002,200000000002,-20873209.0220322201,-22012110.113011921,false,123,'1970-01-01 00:00:00.123456','1970-01-01 00:00:00.123456789','1970-01-01 08:00:00.123456+08','1970-01-01 08:00:00.123456789+08','1970-01-01','中','test数据库语法查询测试！！！@TEST4-14','test数据库语法查询测试！！！@TEST4-15','test数据库语法查询测试！TEST4-16xaa','test数据库语法查询测试！！！@TEST4-17','test数据库语法查询测试！！！@TEST4-18',b'\xca','test数据库语法查询测试！！！@TEST4-20','test数据库语法查询测试！！！@TEST4-21','test数据库语法查询测试！！！@TEST4-22',20002,-20000002,200000000002,-20873209.0220322201,22012110.113011921,true,'test数据库语法查询测试！！！@TEST4-7','test数据库语法查询测试！！！@TEST4-8',b'\xbb','test数据库语法查询测试！！！@TEST4-10','test数据库语法查询测试！！！@TEST4-11','test数据库语法查询测试！！！@TEST4-12','t3','test数据库语法查询测试！！！@TEST4-14','中','test数据库语法查询测试！！！@TEST4-16');
INSERT INTO test_to_char.t1 VALUES(318193261000,5,30003,30000003,300000000003,-33472098.11312001,-39009810.333011921,true,'2015-3-12 10:00:00.234','2015-03-12 10:00:00.123456','2015-03-12 10:00:00.123456789','2015-03-12 18:00:00.123456+08','2015-03-12 18:00:00.123456789+08','2015-03-12','中','test数据库语法查询测试！！！@TEST5-14','test数据库语法查询测试！！！@TEST5-15','test数据库语法查询测试！TEST5-16xaa','test数据库语法查询测试！！！@TEST5-17','test数据库语法查询测试！！！@TEST5-18',b'\xca','test数据库语法查询测试！！！@TEST5-20','test数据库语法查询测试！！！@TEST5-21','test数据库语法查询测试！！！@TEST5-22',-30003,30000003,-300000000003,33472098.11312001,-39009810.333011921,false,'test数据库语法查询测试！！！@TEST5-7','test数据库语法查询测试！！！@TEST5-8',b'\xcc','test数据库语法查询测试！！！@TEST5-10','test数据库语法查询测试！！！@TEST5-11','test数据库语法查询测试！！！@TEST5-12','t3','test数据库语法查询测试！！！@TEST5-14','中','test数据库语法查询测试！！！@TEST5-16');
INSERT INTO test_to_char.t1 VALUES(318993291090,6,-10001,10000001,-100000000001,1047200.00312001,1109810.113011921,false,'2023-6-23 05:00:00.55','2023-06-23 05:00:00.123456','2023-06-23 05:00:00.123456789','2023-06-23 13:00:00.123456+08','2023-06-23 13:00:00.123456789+08','2023-06-23','中','test数据库语法查询测试！！！@TEST6-14','test数据库语法查询测试！！！@TEST6-15','test数据库语法查询测试！TEST6-16xaa','test数据库语法查询测试！！！@TEST6-17','test数据库语法查询测试！！！@TEST6-18',b'\xca','test数据库语法查询测试！！！@TEST6-20','test数据库语法查询测试！！！@TEST6-21','test数据库语法查询测试！！！@TEST6-22',10001,-10000001,100000000001,424721.022311,4909810.11301191,true,'test数据库语法查询测试！！！@TEST6-7','test数据库语法查询测试！！！@TEST6-8',b'\xdd','test数据库语法查询测试！！！@TEST6-10','test数据库语法查询测试！！！@TEST6-11','test数据库语法查询测试！！！@TEST6-12','t3','test数据库语法查询测试！！！@TEST6-14','中','test数据库语法查询测试！！！@TEST6-16');
INSERT INTO test_to_char.t1 VALUES(318995291029,7,-20002,20000002,-200000000002,20873209.0220322201,22012110.113011921,true,'2016-7-17 20:12:00.12','2016-07-17 20:12:00.123456','2016-07-17 20:12:00.123456789','2016-07-18 04:12:00.123456+08','2016-07-18 04:12:00.123456789+08','2016-07-17','中','test数据库语法查询测试！！！@TEST7-14','test数据库语法查询测试！！！@TEST7-15','test数据库语法查询测试！TEST7-16xaa','test数据库语法查询测试！！！@TEST7-17','test数据库语法查询测试！！！@TEST7-18',b'\xca','test数据库语法查询测试！！！@TEST7-20','test数据库语法查询测试！！！@TEST7-21','test数据库语法查询测试！！！@TEST7-22',-20002,20000002,-200000000002,555500.0055505,55505532.553015321,false,'test数据库语法查询测试！！！@TEST7-7','test数据库语法查询测试！！！@TEST7-8',b'\xee','test数据库语法查询测试！！！@TEST7-10','test数据库语法查询测试！！！@TEST7-11','test数据库语法查询测试！！！@TEST7-12','t3','test数据库语法查询测试！！！@TEST7-14','中','test数据库语法查询测试！！！@TEST7-16');
INSERT INTO test_to_char.t1 VALUES(318995302501,8,-30003,30000003,-300000000003,33472098.11312001,39009810.333011921,false,4565476,'1970-01-01 01:16:05.123456','1970-01-01 01:16:05.123456789','1970-01-01 09:16:05.123456+08','1970-01-01 09:16:05.123456789+08','1970-01-01','中','test数据库语法查询测试！！！@TEST8-14','test数据库语法查询测试！！！@TEST8-15','test数据库语法查询测试！TEST8-16xaa','test数据库语法查询测试！！！@TEST8-17','test数据库语法查询测试！！！@TEST8-18',b'\xca','test数据库语法查询测试！！！@TEST8-20','test数据库语法查询测试！！！@TEST8-21','test数据库语法查询测试！！！@TEST8-22',30003,-30000003,300000000003,6900.0012345,6612.1215,true,'test数据库语法查询测试！！！@TEST8-7','test数据库语法查询测试！！！@TEST8-8',b'\xff','test数据库语法查询测试！！！@TEST8-10','test数据库语法查询测试！！！@TEST8-11','test数据库语法查询测试！！！@TEST8-12','t3','test数据库语法查询测试！！！@TEST8-14','中','test数据库语法查询测试！！！@TEST8-16');
INSERT INTO test_to_char.t1 VALUES('2001-12-9 09:48:12.30',9,null,null,null,null,null,null,null,NULL,NULL,NULL,NULL,NULL,null,null,null,null,null,null,null,null,null,null,30000,null,null,null,null,true,null,'test数据库语法查询测试！！！@TESTnull',null,null,null,null,null,'test数据库语法查询测试！！！@TESTnull',null,'test数据库语法查询测试！！！@TESTnull');
INSERT INTO test_to_char.t1 VALUES('2002-2-22 10:48:12.899',10,32767,-2147483648,9223372036854775807,-99999999991.9999999991,9999999999991.999999999991,true,'2020-10-1 12:00:01.0','2020-10-01 12:00:01.123456','2020-10-01 12:00:01.123456789','2020-10-01 20:00:01.123456+08','2020-10-01 20:00:01.123456789+08','2020-10-01','中','test数据库语法查询测试！！！@TEST10-14','test数据库语法查询测试！！！@TEST10-15','test数据库语法查询测试！TEST10-16xaa','test数据库语法查询测试！！！@TEST10-17','test数据库语法查询测试！！！@TEST10-18',b'\xca','test数据库语法查询测试！！！@TEST10-20','test数据库语法查询测试！！！@TEST10-21','test数据库语法查询测试！！！@TEST10-22',1,111,1111111,1472011.12345,1109810.113011921,false,'test数据库语法查询测试！！！@TEST10-7','test数据库语法查询测试！！！@TEST10-8',b'\xcc','test数据库语法查询测试！！！@TEST10-10','test数据库语法查询测试！！！@TEST10-11','test数据库语法查询测试！！！@TEST10-12','t3','test数据库语法查询测试！！！@TEST10-14','中','test数据库语法查询测试！！！@TEST10-16');
INSERT INTO test_to_char.t1 VALUES('2003-10-1 11:48:12.1',11,-32768,2147483647,-9223372036854775808,99999999991.9999999991,-9999999999991.999999999991,false,28372987421,'1970-11-25 09:23:07.123456','1970-11-25 09:23:07.123456789','1970-11-25 17:23:07.123456+08','1970-11-25 17:23:07.123456789+08','1970-11-25','中','test数据库语法查询测试！！！@TEST11-14','test数据库语法查询测试！！！@TEST11-15','test数据库语法查询测试！TEST11-16xaa','test数据库语法查询测试！！！@TEST11-17','test数据库语法查询测试！！！@TEST11-18',b'\xca','test数据库语法查询测试！！！@TEST11-20','test数据库语法查询测试！！！@TEST11-21','test数据库语法查询测试！！！@TEST11-22',2,222,2222222,2221398001.0312001,2309810.89781,true,'test数据库语法查询测试！！！@TEST11-7','test数据库语法查询测试！！！@TEST11-8',b'\xcc','test数据库语法查询测试！！！@TEST11-10','test数据库语法查询测试！！！@TEST11-11','test数据库语法查询测试！！！@TEST11-12','t3','test数据库语法查询测试！！！@TEST11-14','中','test数据库语法查询测试！！！@TEST11-16');
INSERT INTO test_to_char.t1 VALUES('2004-9-9 00:00:00.9',12,12000,12000000,120000000000,-12000021.003125,-122209810.1131921,true,'2129-3-1 12:00:00.011','2129-03-01 12:00:00.123456','2129-03-01 12:00:00.123456789','2129-03-01 20:00:00.123456+08','2129-03-01 20:00:00.123456789+08','2129-03-01','z','aaaaaabbbbbbcccccc','aaaaaabbbbbbcccccc','aaaaaabbbbbbcccccc','aaaaaabbbbbbcccccc','aaaaaabbbbbbcccccc','c','aaaaaabbbbbbcccccc','aaaaaabbbbbbcccccc','aaaaaabbbbbbcccccc',-10001,-10000001,-100000000001,1047200.00312001,1109810.113011921,false,'aaaaaabbbbbbcccccc','b','z','aaaaaabbbbbbcccccc','aaaaaabbbbbbcccccc','aaaaaabbbbbbcccccc','ty','aaaaaabbbbbbcccccc','u','aaaaaabbbbbbcccccc');
INSERT INTO test_to_char.t1 VALUES('2004-12-31 12:10:10.911',13,23000,23000000,230000000000,-23000088.665120604,-122209810.1131921,true,'2020-12-31 23:59:59.999','2020-12-31 23:59:59.123456','2020-12-31 23:59:59.123456789','2021-01-01 00:00:00.123456+08','2021-01-01 00:00:00.123456789+08','2020-12-31','B','SSSSSSDDDDDDKKKKKK','SSSSSSDDDDDDKKKKKK','SSSSSSDDDDDDKKKKKK','SSSSSSDDDDDDKKKKKK','SSSSSSDDDDDDKKKKKK','V','SSSSSSDDDDDDKKKKKK','SSSSSSDDDDDDKKKKKK','SSSSSSDDDDDDKKKKKK',20002,20000002,200000000002,1047200.00312001,1109810.113011921,false,'SSSSSSDDDDDDKKKKKK','O','P','SSSSSSDDDDDDKKKKKK','SSSSSSDDDDDDKKKKKK','SSSSSSDDDDDDKKKKKK','WL','SSSSSSDDDDDDKKKKKK','N','SSSSSSDDDDDDKKKKKK');
INSERT INTO test_to_char.t1 VALUES('2008-2-29 2:10:10.111',14,32767,34000000,340000000000,-43000079.07812032,-122209810.1131921,true,'1975-3-11 00:00:00.0','1975-03-11 00:00:00.123456','1975-03-11 00:00:00.123456789','1975-03-11 08:00:00.123456+08','1975-03-11 08:00:00.123456789+08','1975-03-11','2','1234567890987654321','1234567890987654321','1234567890987654321','1234567890987654321','1234567890987654321','9','1234567890987654321','1234567890987654321','1234567890987654321',-10001,-10000001,-100000000001,1047200.00312001,1109810.113011921,false,'1234567890987654321','8','7','1234567890987654321','1234567890987654321','1234567890987654321','65','1234567890987654321','4','1234567890987654321');
INSERT INTO test_to_char.t1 VALUES('2012-02-29 1:10:10.000',15,-32767,-34000000,-340000000000,43000079.07812032,122209810.1131921,true,'2099-9-1 11:01:00.111','2099-09-01 11:01:00.123456','2099-09-01 11:01:00.123456789','2099-09-01 19:01:00.123456+08','2099-09-01 19:01:00.123456789+08','2099-09-01','2','数据库语法查询测试','数据库语法查询测试','数据库语法查询测试','数据库语法查询测试','数据库语法查询测试','9','数据库语法查询测试','数据库语法查询测试','数据库语法查询测试',10001,10000001,100000000001,-1047200.00312001,-1109810.113011921,true,'数据库语法查询测试','8','7','数据库语法查询测试','数据库语法查询测试','数据库语法查询测试','65','数据库语法查询测试','4','数据库语法查询测试');
INSERT INTO test_to_char.t1 VALUES(1344618710110,16,11111,-11111111,111111111111,-11111.11111,11111111.11111111,false,'2017-12-11 09:10:00.200','2017-12-11 09:10:00.123456','2017-12-11 09:10:00.123456789','2017-12-11 17:10:00.123456+08','2017-12-11 17:10:00.123456789+08','2017-12-11',e'\'',e'\'',e'\'',e'\'',e'\'',e'\'',e'\'',e'\'',e'\'',e'\'',0,0,0,0,0,false,e'\'',e'\'',e'\'',e'\'',e'\'',e'\'',e'\'',e'\'',e'\'',e'\'');
INSERT INTO test_to_char.t1 VALUES(1374618710110,17,-11111,11111111,-111111111111,11111.11111,-11111111.11111111,true,'2036-2-3 10:10:00.089','2036-02-03 10:10:00.123456','2036-02-03 10:10:00.123456789','2036-02-03 18:10:00.123456+08','2036-02-03 18:10:00.123456789+08','2036-02-03',e'\ ',e'\ ',e'\ ',e'\ ',e'\ ',e'\ ',e'\ ',e'\ ',e'\ ',e'\ ',0,0,0,0,0,false,e'\ ',e'\ ',e'\ ',e'\ ',e'\ ',e'\ ',e'\ ',e'\ ',e'\ ',e'\ ');
INSERT INTO test_to_char.t1 VALUES(1574618710110,18,22222,-22222222,222222222222,-22222.22222,22222222.22222222,false,'2012-1-1 12:12:00.049','2012-01-01 12:12:00.123456','2012-01-01 12:12:00.123456789','2012-01-01 20:12:00.123456+08','2012-01-01 20:12:00.123456789+08','2012-01-01',e'\\',e'\\\\\\\\',e'\\\\\\\\',e'\\\\\\\\',e'\\\\\\\\',e'\\\\\\\\',e'\ ',e'\\\\\\\\',e'\\\\\\\\',e'\\\\\\\\',0,0,0,0,0,false,e'\\\\\\\\',e'\\\\\\\\',e'\ ',e'\\\\\\\\',e'\\\\\\\\',e'\\\\\\\\',e'\\',e'\\\\\\\\',e'\\',e'\\\\\\\\');
INSERT INTO test_to_char.t1 VALUES(1874618710110,19,-22222,22222222,-222222222222,22222.22222,-22222222.22222222,true,'1980-6-27 19:17:00.123','1980-06-27 19:17:00.123456','1980-06-27 19:17:00.123456789','1980-06-28 03:17:00.123456+08','1980-06-28 03:17:00.123456789+08','1980-06-27','\','\\\\\\\\','\\\\\\\\','\\\\\\\\','\\\\\\\\','\\\\\\\\',' ','\\\\\\\\','\\\\\\\\','\\\\\\\\',0,0,0,0,0,false,'\\\\\\\\','\\\\\\\\',' ','\\\\\\\\','\\\\\\\\','\\\\\\\\','\ ','\\\\\\\\','\','\\\\\\\\');
INSERT INTO test_to_char.t1 VALUES(9223372036000,20,-1,1,-1,1.125,-2.125,false,'2020-1-1 12:00:00.000','2020-01-01 12:00:00.123456','2020-01-01 12:00:00.123456789','2020-01-01 20:00:00.123456+08','2020-01-01 20:00:00.123456789+08','2020-01-01','\','\0\0中文te@@~eng TE./。\0\\0\0','\0\0中文te@@~eng TE./。\0\\0\0','\0\0中文te@@~eng TE./。\0\\0\0','\0\0中文te@@~eng TE./。\0\\0\0','\0\0中文te@@~eng TE./。\0\\0\0',' ','中文te@@~eng TE./','\0\0中文te@@~eng TE./。\0\\0\0','\0\0中文te@@~eng TE./。\0\\0\0',0,0,0,0,0,false,'\0\0中文te@@~eng TE./。\0\\0\0','\0\0中文te@@~eng TE./。\0\\0\0',' ','中文te@@~eng TE./。','\0\0中文te@@~eng TE./。\0\\0\0','\0\0中文te@@~eng TE./。\0\\0\0','\ ','\0\0中文te@@~eng TE./。\0\\0\0','\','\0\0中文te@@~eng TE./。\0\\0\0');
INSERT INTO test_to_char.t1 VALUES(-62167219200000,21,-1,1,-1,1.125,-2.125,false,'2020-1-1 12:00:00.000','2020-01-01 12:00:00.123456','2020-01-01 12:00:00.123456789','2020-01-01 20:00:00.123456+08','2020-01-01 20:00:00.123456789+08','2020-01-01','\','\0\0中文te@@~eng TE./。\0\\0\0','\0\0中文te@@~eng TE./。\0\\0\0','\0\0中文te@@~eng TE./。\0\\0\0','\0\0中文te@@~eng TE./。\0\\0\0','\0\0中文te@@~eng TE./。\0\\0\0',' ','中文te@@~eng TE./','\0\0中文te@@~eng TE./。\0\\0\0','\0\0中文te@@~eng TE./。\0\\0\0',0,0,0,0,0,false,'\0\0中文te@@~eng TE./。\0\\0\0','\0\0中文te@@~eng TE./。\0\\0\0',' ','中文te@@~eng TE./。','\0\0中文te@@~eng TE./。\0\\0\0','\0\0中文te@@~eng TE./。\0\\0\0','\ ','\0\0中文te@@~eng TE./。\0\\0\0','\','\0\0中文te@@~eng TE./。\0\\0\0');
INSERT INTO test_to_char.t1 VALUES('1900-1-1 12:12:12',22,-1,1,-1,1.125,-2.125,false,'2020-1-1 12:00:00.000','2020-01-01 12:00:00.123456','2020-01-01 12:00:00.123456789','2020-01-01 20:00:00.123456+08','2020-01-01 20:00:00.123456789+08','2020-01-01','\','\0\0中文te@@~eng TE./。\0\\0\0','\0\0中文te@@~eng TE./。\0\\0\0','\0\0中文te@@~eng TE./。\0\\0\0','\0\0中文te@@~eng TE./。\0\\0\0','\0\0中文te@@~eng TE./。\0\\0\0',' ','中文te@@~eng TE./','\0\0中文te@@~eng TE./。\0\\0\0','\0\0中文te@@~eng TE./。\0\\0\0',0,0,0,0,0,false,'\0\0中文te@@~eng TE./。\0\\0\0','\0\0中文te@@~eng TE./。\0\\0\0',' ','中文te@@~eng TE./。','\0\0中文te@@~eng TE./。\0\\0\0','\0\0中文te@@~eng TE./。\0\\0\0','\ ','\0\0中文te@@~eng TE./。\0\\0\0','\','\0\0中文te@@~eng TE./。\0\\0\0');
INSERT INTO test_to_char.t1 VALUES('0000-1-1 00:00:00',23,-1,1,-1,1.125,-2.125,false,'2020-1-1 12:00:00.000','2020-01-01 12:00:00.123456','2020-01-01 12:00:00.123456789','2020-01-01 20:00:00.123456+08','2020-01-01 20:00:00.123456789+08','2020-01-01','\','\0\0中文te@@~eng TE./。\0\\0\0','\0\0中文te@@~eng TE./。\0\\0\0','\0\0中文te@@~eng TE./。\0\\0\0','\0\0中文te@@~eng TE./。\0\\0\0','\0\0中文te@@~eng TE./。\0\\0\0',' ','中文te@@~eng TE./','\0\0中文te@@~eng TE./。\0\\0\0','\0\0中文te@@~eng TE./。\0\\0\0',0,0,0,0,0,false,'\0\0中文te@@~eng TE./。\0\\0\0','\0\0中文te@@~eng TE./。\0\\0\0',' ','中文te@@~eng TE./。','\0\0中文te@@~eng TE./。\0\\0\0','\0\0中文te@@~eng TE./。\0\\0\0','\ ','\0\0中文te@@~eng TE./。\0\\0\0','\','\0\0中文te@@~eng TE./。\0\\0\0');
INSERT INTO test_to_char.t1 VALUES('2970-1-1 00:00:00',24,-1,1,-1,1.125,-2.125,false,'2020-1-1 12:00:00.000','2020-01-01 12:00:00.123456','2020-01-01 12:00:00.123456789','2020-01-01 20:00:00.123456+08','2020-01-01 20:00:00.123456789+08','2020-01-01','\','\0\0中文te@@~eng TE./。\0\\0\0','\0\0中文te@@~eng TE./。\0\\0\0','\0\0中文te@@~eng TE./。\0\\0\0','\0\0中文te@@~eng TE./。\0\\0\0','\0\0中文te@@~eng TE./。\0\\0\0',' ','中文te@@~eng TE./','\0\0中文te@@~eng TE./。\0\\0\0','\0\0中文te@@~eng TE./。\0\\0\0',0,0,0,0,0,false,'\0\0中文te@@~eng TE./。\0\\0\0','\0\0中文te@@~eng TE./。\0\\0\0',' ','中文te@@~eng TE./。','\0\0中文te@@~eng TE./。\0\\0\0','\0\0中文te@@~eng TE./。\0\\0\0','\ ','\0\0中文te@@~eng TE./。\0\\0\0','\','\0\0中文te@@~eng TE./。\0\\0\0');
INSERT INTO test_to_char.t1 VALUES(2500000000000,25,100,10000,100000000,100.5,100.5,true,1000000000000,'2001-09-09 01:46:40.123456','2001-09-09 01:46:40.123456789','2001-09-09 09:46:40.123456+08','2001-09-09 09:46:40.123456789+08','2001-09-09','2','1234567890','1234567890','1234567890','1234567890','1234567890',b'1234567890',b'1234567890','1234567890','1234567890',100,10000,100000000,100.5,100.5,true,'1234567890','1234567890',b'1234567890',b'1234567890','1234567890','1234567890','12','1234567890','3','1234567890');
SELECT id, k_timestamp, e7 FROM test_to_char.t1 ORDER BY id;

USE defaultdb;

CREATE DATABASE IF NOT EXISTS test_to_char_rel;
DROP TABLE IF EXISTS test_to_char_rel.t1;
CREATE TABLE test_to_char_rel.t1(
    tp  TIMESTAMPTZ NOT NULL,
    id  INT NOT NULL,
    e1  INT2,
    e2  INT,
    e3  INT8,
    e4  FLOAT4,
    e5  FLOAT8,
    e6  BOOL,
    e7  TIMESTAMP,
    e8  DATE,
    e9  NCHAR(255),
    e10 VARCHAR(4096),
    e11 CHAR,
    e12 NCHAR,
    e13 NVARCHAR(4096),
    e14 VARBYTES,
    e15 VARCHAR,
    e16 NVARCHAR,
    e17 BLOB,
    e18 CLOB
);
INSERT INTO test_to_char_rel.t1 VALUES('1900-01-01 12:12:12.000+00:00',22,22,44,220000000000,22.25,22.5,TRUE,'1900-01-01 12:12:12.000','1900-01-01','1900-01-01','1900-01-01 12:12:12.000','A','B','第22行',b'abc','varchar-22','中文22',b'blob','clob-22');
INSERT INTO test_to_char_rel.t1 VALUES('1970-01-01 00:00:00.000+00:00',1,1,2,10000000000,1.25,1.5,FALSE,'1970-01-01 00:00:00.000','1970-01-01','1970-01-01','1970-01-01 00:00:00.000','A','B','第1行',b'abc','varchar-1','中文1',b'blob','clob-1');
INSERT INTO test_to_char_rel.t1 VALUES('1970-01-01 00:00:00.001+00:00',2,2,4,20000000000,2.25,2.5,TRUE,'1970-01-01 00:00:00.001','1970-01-01','1970-01-01','1970-01-01 00:00:00.001','A','B','第2行',b'abc','varchar-2','中文2',b'blob','clob-2');
INSERT INTO test_to_char_rel.t1 VALUES('1976-10-20 12:00:12.123+00:00',3,3,6,30000000000,3.25,3.5,FALSE,'1976-10-20 12:00:12.123','1976-10-20','1976-10-20','1976-10-20 12:00:12.123','A','B','第3行',b'abc','varchar-3','中文3',b'blob','clob-3');
INSERT INTO test_to_char_rel.t1 VALUES('1979-02-28 11:59:01.999+00:00',4,4,8,40000000000,4.25,4.5,TRUE,'1979-02-28 11:59:01.999','1979-02-28','1979-02-28','1979-02-28 11:59:01.999','A','B','第4行',b'abc','varchar-4','中文4',b'blob','clob-4');
INSERT INTO test_to_char_rel.t1 VALUES('1980-01-31 19:01:01.000+00:00',5,5,10,50000000000,5.25,5.5,FALSE,'1980-01-31 19:01:01.000','1980-01-31','1980-01-31','1980-01-31 19:01:01.000','A','B','第5行',b'abc','varchar-5','中文5',b'blob','clob-5');
INSERT INTO test_to_char_rel.t1 VALUES('1980-02-10 01:14:51.090+00:00',6,6,12,60000000000,6.25,6.5,TRUE,'1980-02-10 01:14:51.090','1980-02-10','1980-02-10','1980-02-10 01:14:51.090','A','B','第6行',b'abc','varchar-6','中文6',b'blob','clob-6');
INSERT INTO test_to_char_rel.t1 VALUES('1980-02-10 01:48:11.029+00:00',7,7,14,70000000000,7.25,7.5,FALSE,'1980-02-10 01:48:11.029','1980-02-10','1980-02-10','1980-02-10 01:48:11.029','A','B','第7行',b'abc','varchar-7','中文7',b'blob','clob-7');
INSERT INTO test_to_char_rel.t1 VALUES('1980-02-10 01:48:22.501+00:00',8,8,16,80000000000,8.25,8.5,TRUE,'1980-02-10 01:48:22.501','1980-02-10','1980-02-10','1980-02-10 01:48:22.501','A','B','第8行',b'abc','varchar-8','中文8',b'blob','clob-8');
INSERT INTO test_to_char_rel.t1 VALUES('2001-12-09 09:48:12.300+00:00',9,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL);
INSERT INTO test_to_char_rel.t1 VALUES('2002-02-22 10:48:12.899+00:00',10,10,20,100000000000,10.25,10.5,TRUE,'2002-02-22 10:48:12.899','2002-02-22','2002-02-22','2002-02-22 10:48:12.899','A','B','第10行',b'abc','varchar-10','中文10',b'blob','clob-10');
INSERT INTO test_to_char_rel.t1 VALUES('2003-10-01 11:48:12.100+00:00',11,11,22,110000000000,11.25,11.5,FALSE,'2003-10-01 11:48:12.100','2003-10-01','2003-10-01','2003-10-01 11:48:12.100','A','B','第11行',b'abc','varchar-11','中文11',b'blob','clob-11');
INSERT INTO test_to_char_rel.t1 VALUES('2004-09-09 00:00:00.900+00:00',12,12,24,120000000000,12.25,12.5,TRUE,'2004-09-09 00:00:00.900','2004-09-09','2004-09-09','2004-09-09 00:00:00.900','A','B','第12行',b'abc','varchar-12','中文12',b'blob','clob-12');
INSERT INTO test_to_char_rel.t1 VALUES('2004-12-31 12:10:10.911+00:00',13,13,26,130000000000,13.25,13.5,FALSE,'2004-12-31 12:10:10.911','2004-12-31','2004-12-31','2004-12-31 12:10:10.911','A','B','第13行',b'abc','varchar-13','中文13',b'blob','clob-13');
INSERT INTO test_to_char_rel.t1 VALUES('2008-02-29 02:10:10.111+00:00',14,14,28,140000000000,14.25,14.5,TRUE,'2008-02-29 02:10:10.111','2008-02-29','2008-02-29','2008-02-29 02:10:10.111','A','B','第14行',b'abc','varchar-14','中文14',b'blob','clob-14');
INSERT INTO test_to_char_rel.t1 VALUES('2012-02-29 01:10:10.000+00:00',15,15,30,150000000000,15.25,15.5,FALSE,'2012-02-29 01:10:10.000','2012-02-29','2012-02-29','2012-02-29 01:10:10.000','A','B','第15行',b'abc','varchar-15','中文15',b'blob','clob-15');
INSERT INTO test_to_char_rel.t1 VALUES('2012-08-10 17:11:50.110+00:00',16,16,32,160000000000,16.25,16.5,TRUE,'2012-08-10 17:11:50.110','2012-08-10','2012-08-10','2012-08-10 17:11:50.110','A','B','第16行',b'abc','varchar-16','中文16',b'blob','clob-16');
INSERT INTO test_to_char_rel.t1 VALUES('2013-07-23 22:31:50.110+00:00',17,17,34,170000000000,17.25,17.5,FALSE,'2013-07-23 22:31:50.110','2013-07-23','2013-07-23','2013-07-23 22:31:50.110','A','B','第17行',b'abc','varchar-17','中文17',b'blob','clob-17');
INSERT INTO test_to_char_rel.t1 VALUES('2019-11-24 18:05:10.110+00:00',18,18,36,180000000000,18.25,18.5,TRUE,'2019-11-24 18:05:10.110','2019-11-24','2019-11-24','2019-11-24 18:05:10.110','A','B','第18行',b'abc','varchar-18','中文18',b'blob','clob-18');
INSERT INTO test_to_char_rel.t1 VALUES('2029-05-27 23:25:10.110+00:00',19,19,38,190000000000,19.25,19.5,FALSE,'2029-05-27 23:25:10.110','2029-05-27','2029-05-27','2029-05-27 23:25:10.110','A','B','第19行',b'abc','varchar-19','中文19',b'blob','clob-19');
INSERT INTO test_to_char_rel.t1 VALUES('2049-03-22 04:26:40.000+00:00',25,25,50,250000000000,25.25,25.5,FALSE,'2049-03-22 04:26:40.000','2049-03-22','2049-03-22','2049-03-22 04:26:40.000','A','B','第25行',b'abc','varchar-25','中文25',b'blob','clob-25');
INSERT INTO test_to_char_rel.t1 VALUES('2262-04-11 23:47:16.000+00:00',20,20,40,200000000000,20.25,20.5,TRUE,'2262-04-11 23:47:16.000','2262-04-11','2262-04-11','2262-04-11 23:47:16.000','A','B','第20行',b'abc','varchar-20','中文20',b'blob','clob-20');
INSERT INTO test_to_char_rel.t1 VALUES('2970-01-01 00:00:00.000+00:00',24,24,48,240000000000,24.25,24.5,TRUE,'2970-01-01 00:00:00.000','2970-01-01','2970-01-01','2970-01-01 00:00:00.000','A','B','第24行',b'abc','varchar-24','中文24',b'blob','clob-24');
SELECT count(*) AS c FROM test_to_char_rel.t1;


SELECT to_char(k_timestamp, 'YYYY-MM-DD HH24:MI:SS.MS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e8, 'YYYY-MM-DD HH24:MI:SS.US') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e9, 'YYYY-MM-DD HH24:MI:SS.US') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e10, 'YYYY-MM-DD HH24:MI:SS.US') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e11, 'YYYY-MM-DD HH24:MI:SS.US') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e12, 'YYYY-MM-DD') AS r FROM test_to_char.t1;
SELECT to_char(e13, 'HH24:MI:SS.US') AS r FROM test_to_char.t1;
SELECT to_char(cast(k_timestamp AS TIMESTAMP), 'YYYY-MM-DD HH24:MI:SS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(cast(k_timestamp AS DATE), 'YYYY-MM-DD') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(timestamp '2025-08-15 14:03:09.123456', 'YYYY-MM-DD HH24:MI:SS.US') AS r;
SELECT to_char(timestamptz '2025-08-15 14:03:09.123456+08:00', 'YYYY-MM-DD HH24:MI:SS.US') AS r;
SELECT to_char(date '2025-08-15', 'YYYY-MM-DD') AS r;
SELECT to_char(k_timestamp + INTERVAL '1 day', 'YYYY-MM-DD HH24:MI:SS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp - INTERVAL '1 hour', 'YYYY-MM-DD HH24:MI:SS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e7 + INTERVAL '2 days', 'YYYY-MM-DD HH24:MI:SS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp + INTERVAL '15 days', 'YYYY-MM-DD') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SET timezone=0;
SELECT to_char(date_trunc('day', k_timestamp), 'YYYY-MM-DD HH24:MI:SS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(date_trunc('month', k_timestamp), 'YYYY-MM-DD HH24:MI:SS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(time_bucket(k_timestamp, '1h'), 'YYYY-MM-DD HH24:MI:SS') AS r FROM test_to_char.t1 GROUP BY time_bucket(k_timestamp, '1h') ORDER BY 1;
--SELECT to_char(time_bucket_gapfill(k_timestamp, '1h'), 'YYYY-MM-DD HH24:MI:SS') AS r FROM test_to_char.t1 GROUP BY time_bucket_gapfill(k_timestamp, '1h') ORDER BY 1;
SELECT to_char(first(k_timestamp), 'YYYY-MM-DD HH24:MI:SS') AS f, to_char(last(k_timestamp), 'YYYY-MM-DD HH24:MI:SS') AS l FROM test_to_char.t1;
SELECT to_char(concat('2025-08-15', ' 14:03:09'), 'YYYY') AS r;
SELECT to_char(cast('2025-08-15 14:03:09' AS VARCHAR), 'YYYY') AS r;
SELECT to_char(substring('2025-08-15 14:03:09', 1, 10), 'YYYY') AS r;
SELECT to_char(e1, 'YYYY') AS r FROM test_to_char.t1;
SELECT to_char(e2, 'YYYY') AS r FROM test_to_char.t1;
SELECT to_char(e4, 'YYYY') AS r FROM test_to_char.t1;
SELECT to_char(e6, 'YYYY') AS r FROM test_to_char.t1;
SELECT to_char(e19, 'YYYY') AS r FROM test_to_char.t1;
SELECT to_char(code1, 'YYYY') AS r FROM test_to_char.t1;
SELECT to_char(e7, 'YYYY') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'YYYY-MM-DD HH24:MI:SS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'yyyy/MM/dd HH24:MI:SS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'YYYYMMDDHH24MISS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, concat('YYYY', '-MM-DD')) AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, substr('YYYY-MM-DD HH24:MI:SS', 1, 10)) AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'YYYY' || '-MM') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'YYYY') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'yyyy') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'MM') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'mm') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'DD') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'dd') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'HH24') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'hh24') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'HH12') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'hh12') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'MI') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'mi') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'SS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'ss') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'MS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'ms') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'US') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'us') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'NS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'ns') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'YYY') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'yyy') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'YY') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'yy') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'Y') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'y') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'DDD') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'ddd') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'ID') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'id') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'SSSS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'SSSSS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'MONTH') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'Month') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'month') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'MON') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'Mon') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'mon') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'DAY') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'Day') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'day') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'DY') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'Dy') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'dy') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'IW') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'WW') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'W') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'AM') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'PM') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'am') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'pm') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'MS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'US') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'NS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e7, 'MS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e7, 'US') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e7, 'NS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e8, 'MS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e8, 'US') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e8, 'NS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e9, 'MS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e9, 'US') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e9, 'NS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e10, 'US') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e10, 'NS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e11, 'NS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e12, 'YYYY-MM-DD') AS r FROM test_to_char.t1;
SELECT to_char(e12, 'DDD') AS r FROM test_to_char.t1;
SELECT to_char(e13, 'HH24:MI:SS.US') AS r FROM test_to_char.t1;
SELECT to_char(e13, 'HH12:MI AM') AS r FROM test_to_char.t1;
SET timezone=8;
SELECT to_char(e10, 'TZH') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SET timezone=0;
SELECT to_char(e10, 'TZH') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SET timezone=8;
SELECT to_char(e10, 'TZ') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SET timezone=0;
SELECT to_char(e10, 'TZ') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e10, 'tz') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SET timezone=8;
SELECT to_char(e10, 'YYYY-MM-DD HH24:MI:SS.MS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SET timezone=0;
SELECT to_char(e10, 'YYYY-MM-DD HH24:MI:SS.MS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SET timezone=-5;
SELECT to_char(e10, 'YYYY-MM-DD HH24:MI:SS.MS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SET timezone=0;
SET timezone=-5;
SELECT to_char(e10, 'TZH') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SET timezone=0;
SET timezone=8;
SELECT to_char(e11, 'YYYY-MM-DD HH24:MI:SS.NS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SET timezone=0;
SET timezone=8;
SELECT to_char(e7, 'TZH') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SET timezone=0;
SELECT to_char(k_timestamp, 'abc') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'YYYY-ABC') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'Q') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'HH') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'FMYYYY') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(date '2025-08-15', 'abc') AS r;
SELECT to_char(k_timestamp, '') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, ' ') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'HH25') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'hh25') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'HH13') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'hh13') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(timestamp '2025-08-15 14:03:09', 'YYYY MM-DD HH25') AS r;
SELECT to_char(timestamp '2025-13-01 00:00:00', 'YYYY-MM-DD HH24:MI:SS') AS r;
SELECT to_char(timestamp '2025-01-33 00:00:00', 'YYYY-MM-DD HH24:MI:SS') AS r;
SELECT to_char(timestamp '2025-01-01 25:00:00', 'YYYY-MM-DD HH24:MI:SS') AS r;
SELECT to_char(timestamp '2025-01-01 10:66:00', 'YYYY-MM-DD HH24:MI:SS') AS r;
SELECT to_char(timestamp '2025-01-01 10:10:66', 'YYYY-MM-DD HH24:MI:SS') AS r;
SELECT to_char(date '2025-13-01', 'YYYY-MM-DD HH24:MI:SS') AS r;
SELECT to_char(date '2025-01-33', 'YYYY-MM-DD HH24:MI:SS') AS r;
SELECT to_char(time '25:00:00', 'YYYY-MM-DD HH24:MI:SS') AS r;
SELECT to_char(time '10:66:00', 'YYYY-MM-DD HH24:MI:SS') AS r;
SELECT to_char(time '10:10:66', 'YYYY-MM-DD HH24:MI:SS') AS r;
SELECT to_char(timestamp '-0001-01-01 00:00:00', 'YYYY-MM-DD') AS r;
SELECT to_char(timestamp '2999-12-31 23:59:59', 'YYYY-MM-DD HH24:MI:SS') AS r;
SELECT to_char(timestamp '0001-01-01 00:00:00 BC', 'YYYY-MM-DD') AS r;
SELECT to_char(timestamptz '2999-12-31 23:59:59+08', 'YYYY-MM-DD HH24:MI:SS') AS r;
SELECT to_char(k_timestamp, 'YYYY-MM-DD HH24:MI:SS') AS r FROM test_to_char.t1 WHERE id = 1;
SELECT to_char(k_timestamp, 'HH24:MI:SS.MS') AS r FROM test_to_char.t1 WHERE id = 2;
SELECT to_char(k_timestamp, 'MS') AS r FROM test_to_char.t1 WHERE id = 2;
SELECT to_char(k_timestamp, 'US') AS r FROM test_to_char.t1 WHERE id = 2;
SELECT to_char(k_timestamp, 'NS') AS r FROM test_to_char.t1 WHERE id = 2;
SELECT to_char(k_timestamp, 'HH12') AS r FROM test_to_char.t1 WHERE id = 1;
SELECT to_char(k_timestamp, 'HH24') AS r FROM test_to_char.t1 WHERE id = 1;
SELECT to_char(k_timestamp, 'HH12') AS r FROM test_to_char.t1 WHERE id = 1;
SELECT to_char(k_timestamp, 'AM') AS r FROM test_to_char.t1 WHERE id = 1;
SELECT to_char(k_timestamp, 'DDD') AS r FROM test_to_char.t1 WHERE id = 3;
SELECT to_char(k_timestamp, 'MONTH') AS r FROM test_to_char.t1 WHERE id = 3;
SELECT to_char(k_timestamp, 'YYYY-MM-DD DDD') AS r FROM test_to_char.t1 WHERE id = 14;
SELECT to_char(k_timestamp, 'DDD') AS r FROM test_to_char.t1 WHERE id = 13;
SELECT to_char(k_timestamp, 'YYYY-MM-DD') AS r FROM test_to_char.t1 WHERE id = 4;
SELECT to_char(k_timestamp, 'YYYY-MM-DD W') AS r FROM test_to_char.t1 WHERE id = 5;
SELECT to_char(k_timestamp, 'YYYY-MM-DD MON DY') AS r FROM test_to_char.t1 WHERE id = 22;
SELECT to_char(k_timestamp, 'YYYY-MM-DD') AS r FROM test_to_char.t1 WHERE id = 24;
SELECT to_char(k_timestamp, 'YYYY-MM-DD HH12 PM') AS r FROM test_to_char.t1 WHERE id = 20;
SELECT to_char(k_timestamp, 'YYYY-MM-DD HH12:MI:SS.MS PM') AS r FROM test_to_char.t1 WHERE id = 13;
SET timezone=8;
SELECT to_char(e7, 'YYYY-MM-DD HH24:MI:SS') AS r FROM test_to_char.t1 WHERE id = 13;
SET timezone=0;
SELECT to_char(e7, 'YYYY') AS r FROM test_to_char.t1 WHERE id = 9;
SELECT to_char(k_timestamp, 'YYYY-MM-DD') AS r FROM test_to_char.t1 WHERE id = 23;
SELECT to_char(e7, 'IW') AS r FROM test_to_char.t1 WHERE id = 13;
SELECT to_char(e7, 'WW') AS r FROM test_to_char.t1 WHERE id = 13;
SELECT to_char(k_timestamp, 'ID') AS r FROM test_to_char.t1 WHERE id = 22;
SELECT to_char(k_timestamp, 'id') AS r FROM test_to_char.t1 WHERE id = 22;
SELECT length(to_char(k_timestamp, 'MONTH')) AS r FROM test_to_char.t1 WHERE id = 3;
SELECT length(to_char(k_timestamp, 'DAY')) AS r FROM test_to_char.t1 WHERE id = 3;
SELECT id FROM test_to_char.t1 WHERE to_char(k_timestamp, 'YYYY-MM-DD') = '1976-10-20';
SELECT to_char(date_trunc('day', k_timestamp), 'YYYY-MM-DD') AS d, count(*) AS c FROM test_to_char.t1 GROUP BY to_char(date_trunc('day', k_timestamp), 'YYYY-MM-DD') ORDER BY d;
SELECT id, to_char(k_timestamp, 'YYYY-MM') AS ym FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT length(to_char(k_timestamp, 'YYYY-MM-DD HH24:MI:SS')) AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT id, to_char(k_timestamp, 'YYYY-MM-DD') AS d FROM test_to_char.t1 WHERE to_char(k_timestamp, 'YYYY-MM-DD') LIKE '1976%' ORDER BY k_timestamp;
SELECT id, to_char(k_timestamp, 'YYYY-MM-DD') AS d FROM test_to_char.t1 WHERE to_char(k_timestamp, 'YYYY-MM-DD') LIKE '____-10-__' ORDER BY k_timestamp;
SELECT id, to_char(k_timestamp, 'MONTH') AS m FROM test_to_char.t1 WHERE to_char(k_timestamp, 'MONTH') ILIKE 'oct%' ORDER BY k_timestamp;
SELECT id, to_char(k_timestamp, 'YYYY') AS y FROM test_to_char.t1 WHERE to_char(k_timestamp, 'YYYY') IN ('1976','2004') ORDER BY k_timestamp;
SELECT id, to_char(k_timestamp, 'YYYY') AS y FROM test_to_char.t1 WHERE to_char(k_timestamp, 'YYYY') NOT IN ('1976') ORDER BY k_timestamp;
SELECT id, e12 AS d FROM test_to_char.t1 WHERE e12 LIKE '2021%' ORDER BY k_timestamp;
SELECT id, length(to_char(k_timestamp, 'MONTH')) AS l FROM test_to_char.t1 WHERE length(to_char(k_timestamp, 'MONTH')) = 9 ORDER BY k_timestamp;
SELECT id, concat(to_char(k_timestamp, 'YYYY'), '/', to_char(k_timestamp, 'MM')) AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT id, concat_ws('-', to_char(k_timestamp, 'YYYY'), to_char(k_timestamp, 'MM'), to_char(k_timestamp, 'DD')) AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT id, substring(to_char(k_timestamp, 'YYYY-MM-DD HH24:MI:SS'), 1, 10) AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT id, substr(to_char(k_timestamp, 'YYYY-MM-DD HH24:MI:SS'), 12, 8) AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT id, upper(to_char(k_timestamp, 'mon')) AS u, lower(to_char(k_timestamp, 'MON')) AS l FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT id, trim(to_char(k_timestamp, 'MONTH')) AS m, length(trim(to_char(k_timestamp, 'MONTH'))) AS l FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT id, replace(to_char(k_timestamp, 'YYYY-MM-DD'), '-', '/') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT id, strpos(to_char(k_timestamp, 'YYYY-MM-DD'), '-') AS p FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT id, length(concat(to_char(k_timestamp, 'YYYY'), to_char(k_timestamp, 'MM'))) AS l FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT id, CASE WHEN to_char(k_timestamp, 'YYYY') = '1976' THEN 'yes' ELSE 'no' END AS m FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT id, coalesce(to_char(e7, 'YYYY'), 'NULL') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(min(k_timestamp), 'YYYY-MM-DD HH24:MI:SS') AS mn, to_char(max(k_timestamp), 'YYYY-MM-DD HH24:MI:SS') AS mx FROM test_to_char.t1;
SELECT to_char((SELECT min(k_timestamp) FROM test_to_char.t1), 'YYYY-MM-DD') AS r;
SELECT to_char((SELECT max(k_timestamp) FROM test_to_char.t1) - INTERVAL '1 day', 'YYYY-MM-DD') AS r;
SELECT to_char(d, 'YYYY-MM') AS ym, c FROM (SELECT date_trunc('day', k_timestamp) AS d, count(*) AS c FROM test_to_char.t1 GROUP BY date_trunc('day', k_timestamp)) s ORDER BY ym;
SELECT d FROM (SELECT to_char(k_timestamp, 'YYYY') AS d FROM test_to_char.t1) s WHERE d = '1970' ORDER BY d;
SELECT to_char(t, 'YYYY-MM-DD') AS d FROM (SELECT k_timestamp AS t FROM test_to_char.t1 ORDER BY k_timestamp DESC LIMIT 3) s ORDER BY d;
SELECT id, to_char(k_timestamp, 'YYYY-MM-DD') AS d FROM test_to_char.t1 WHERE k_timestamp IN (SELECT k_timestamp FROM test_to_char.t1 WHERE e7 IS NULL) ORDER BY k_timestamp;
SELECT id, to_char(k_timestamp, 'YYYY-MM-DD') AS d FROM test_to_char.t1 a WHERE EXISTS (SELECT 1 FROM test_to_char.t1 b WHERE b.k_timestamp = a.k_timestamp AND b.e7 IS NULL) ORDER BY k_timestamp;
SELECT count(*) AS c FROM test_to_char.t1 WHERE k_timestamp NOT IN (SELECT k_timestamp FROM test_to_char.t1 WHERE e7 IS NULL);
SELECT d, c FROM (SELECT to_char(date_trunc('day', k_timestamp), 'YYYY-MM-DD') AS d, count(*) AS c FROM test_to_char.t1 GROUP BY date_trunc('day', k_timestamp)) s WHERE c > 1 ORDER BY d;
SELECT to_char(d, 'YYYY-MM-DD') AS d FROM (SELECT date_trunc('day', k_timestamp) AS d FROM test_to_char.t1) s1 ORDER BY d;
SELECT to_char((SELECT k_timestamp FROM test_to_char.t1), 'YYYY') AS r;
SELECT to_char(k_timestamp, 'YYYY') AS y FROM test_to_char.t1 WHERE k_timestamp = (SELECT min(k_timestamp) FROM test_to_char.t1) UNION SELECT to_char(k_timestamp, 'YYYY') FROM test_to_char.t1 WHERE k_timestamp = (SELECT max(k_timestamp) FROM test_to_char.t1) ORDER BY y;
SELECT to_char(e7, 'YYYY') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e7, 'YYY') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e7, 'YY') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e7, 'Y') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e7, 'MM') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e7, 'MON') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e7, 'MONTH') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e7, 'DD') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e7, 'DDD') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e7, 'DY') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e7, 'DAY') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e7, 'HH24') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e7, 'HH12') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e7, 'MI') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e7, 'SS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e7, 'IW') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e7, 'WW') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e7, 'W') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e7, 'ID') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e7, 'SSSSS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e8, 'YYYY') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e9, 'YYYY') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e8, 'MM') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e9, 'MM') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e8, 'DD') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e9, 'DD') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e8, 'HH24') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e9, 'HH24') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e8, 'MI') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e9, 'MI') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e8, 'SS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e9, 'SS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e8, 'MS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e9, 'MS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e8, 'US') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e9, 'US') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e8, 'NS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e9, 'NS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e8, 'DDD') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e9, 'DDD') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e8, 'IW') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e9, 'IW') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e8, 'MONTH') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e9, 'MONTH') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e10, 'YYYY') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e10, 'MM') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e10, 'DD') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e10, 'HH24') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e10, 'MI') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e10, 'SS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e10, 'MS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e10, 'US') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e10, 'TZH') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e10, 'TZ') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e10, 'DY') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e10, 'MON') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e10, 'DDD') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e11, 'YYYY') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e11, 'MM') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e11, 'DD') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e11, 'HH24') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e11, 'MI') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e11, 'SS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e11, 'MS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e11, 'US') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e11, 'NS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e11, 'TZH') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e11, 'TZ') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e11, 'MONTH') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e11, 'DAY') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e12, 'YYYY') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'YYYY/MM/DD') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'DD.MM.YYYY') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'YYYYMMDD') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'HH24MISS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'YYYY年MM月DD日 HH24时MI分SS秒') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'MM/DD/YYYY HH12:MI AM') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'YYYY-MM-DD DDD IW') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'DAY, DD MONTH YYYY') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'SSSSS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'YYYY.MM.DD') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'YY-MM-DD HH24:MI') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e7, 'YYYY/MM/DD HH24:MI:SS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e7, 'DD-MON-YYYY HH12:MI PM') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e7, 'YYYYMMDDHH24MISS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e7, 'YYYY年MM月DD日') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e7, 'MONTH DD, YYYY') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e7, 'IW-DDD') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e7, 'HH24:MI:SS.MS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e7, 'YYYY-MM-DD DAY') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e8, 'YYYY-MM-DD HH24:MI:SS.US') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e8, 'YYYYMMDDHH24MISSUS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e8, 'DDD IW W') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e8, 'YYYY/MM/DD HH24:MI:SS.MS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e9, 'YYYY-MM-DD HH24:MI:SS.NS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e9, 'YYYYMMDDHH24MISSNS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e9, 'DDD IW W') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e9, 'YYYY/MM/DD HH24:MI:SS.US') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SET timezone=8;
SELECT to_char(e10, 'YYYY-MM-DD HH24:MI:SS.MS TZH') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SET timezone=0;
SET timezone=8;
SELECT to_char(e10, 'YYYY-MM-DD HH24:MI:SS TZ') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SET timezone=0;
SET timezone=8;
SELECT to_char(e10, 'YYYY-MM-DD HH24:MI:SS.US TZH') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SET timezone=0;
SET timezone=8;
SELECT to_char(e10, 'TZH:TZ') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SET timezone=0;
SET timezone=8;
SELECT to_char(e10, 'YYYY年MM月DD日 HH24时 TZ') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SET timezone=0;
SET timezone=8;
SELECT to_char(e10, 'HH12:MI:SS AM TZH') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SET timezone=0;
SELECT to_char(e7, 'YY/MM/DD') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e7, 'HH12:MI:SS AM') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e7, 'MONTH DD, YYYY HH12:MI:SS AM') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e7, 'DDD') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e7, 'W') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e7, 'ID') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e8, 'HH12:MI:SS AM') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e8, 'MONTH DD, YYYY') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e8, 'IW W') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e8, 'SSSSS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e9, 'HH12:MI:SS AM') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e9, 'MONTH DD, YYYY') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e9, 'IW W') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e9, 'SSSSS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SET timezone=8;
SELECT to_char(e10, 'DY MON') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SET timezone=0;
SET timezone=8;
SELECT to_char(e10, 'HH24:MI:SS TZ') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SET timezone=0;
SET timezone=8;
SELECT to_char(e10, 'DDD W') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SET timezone=0;
SET timezone=8;
SELECT to_char(e10, 'SSSSS TZH') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SET timezone=0;
SET timezone=8;
SELECT to_char(e11, 'HH12:MI:SS.MS AM') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SET timezone=0;
SET timezone=8;
SELECT to_char(e11, 'MONTH DY') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SET timezone=0;
SET timezone=8;
SELECT to_char(e11, 'DDD IW') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SET timezone=0;
SET timezone=8;
SELECT to_char(e11, 'TZH TZ') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SET timezone=0;
SELECT to_char(date_trunc('year', k_timestamp), 'YYYY-MM-DD HH24:MI:SS.MS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(date_trunc('quarter', k_timestamp), 'YYYY-MM-DD HH24:MI:SS.MS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(date_trunc('month', k_timestamp), 'YYYY-MM-DD HH24:MI:SS.MS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(date_trunc('week', k_timestamp), 'YYYY-MM-DD HH24:MI:SS.MS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(date_trunc('day', k_timestamp), 'YYYY-MM-DD HH24:MI:SS.MS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(date_trunc('hour', k_timestamp), 'YYYY-MM-DD HH24:MI:SS.MS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(date_trunc('minute', k_timestamp), 'YYYY-MM-DD HH24:MI:SS.MS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(date_trunc('second', k_timestamp), 'YYYY-MM-DD HH24:MI:SS.MS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(time_bucket(k_timestamp,'1m'), 'YYYY-MM-DD HH24:MI:SS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(time_bucket(k_timestamp,'1h'), 'YYYY-MM-DD HH24:MI:SS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(time_bucket(k_timestamp,'12h'), 'YYYY-MM-DD HH24:MI:SS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(time_bucket(k_timestamp,'1d'), 'YYYY-MM-DD HH24:MI:SS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(timestamptz '2026-11-05 14:03:09.123456+08:00', 'YYYY') AS r;
SET timezone=0;
SELECT to_char(timestamptz '2026-11-05 14:03:09.123456+08:00', 'IW') AS r;
SELECT to_char(k_timestamp + INTERVAL '1 year', 'YYYY-MM-DD HH24:MI:SS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp + INTERVAL '1 month', 'YYYY-MM-DD HH24:MI:SS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp + INTERVAL '1 week', 'YYYY-MM-DD HH24:MI:SS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp + INTERVAL '1 day', 'YYYY-MM-DD HH24:MI:SS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp + INTERVAL '1 hour', 'YYYY-MM-DD HH24:MI:SS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp + INTERVAL '1 minute', 'YYYY-MM-DD HH24:MI:SS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp + INTERVAL '1 second', 'YYYY-MM-DD HH24:MI:SS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp - INTERVAL '1 day', 'YYYY-MM-DD') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(k_timestamp + INTERVAL '1 day', 'YYYY-MM-DD') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e7 + INTERVAL '1 month', 'YYYY-MM-DD HH24:MI:SS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(e7 - INTERVAL '1 hour', 'YYYY-MM-DD HH24:MI:SS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(cast(k_timestamp as timestamp), 'YYYY-MM-DD HH24:MI:SS.MS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(cast(k_timestamp as date), 'YYYY-MM-DD DDD') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SET timezone=8;
SELECT to_char(cast(k_timestamp as date), 'YYYY-MM-DD') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SET timezone=0;
SELECT to_char(cast(e7 as date), 'YYYY-MM-DD') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SET timezone=8;
SELECT to_char(cast(e10 as timestamp), 'YYYY-MM-DD HH24:MI:SS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SET timezone=0;
SELECT to_char(cast(e11 as timestamp), 'YYYY-MM-DD HH24:MI:SS.US') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(cast(e12 as timestamp), 'YYYY-MM-DD HH24:MI:SS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT to_char(cast(cast(k_timestamp as date) as timestamp), 'YYYY-MM-DD HH24:MI:SS') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT id, lpad(to_char(k_timestamp, 'YYYY'), 6, '0') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT id, rpad(to_char(k_timestamp, 'MM'), 4, '*') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT id, left(to_char(k_timestamp, 'YYYY-MM-DD'), 7) AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT id, right(to_char(k_timestamp, 'YYYY-MM-DD'), 5) AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT id, position('-' in to_char(k_timestamp, 'YYYY-MM-DD')) AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT id, reverse(to_char(k_timestamp, 'YYYY-MM-DD')) AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT id, repeat(to_char(k_timestamp, 'YYYY'), 2) AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT id, to_char(k_timestamp, 'YYYY') || to_char(k_timestamp, 'MM') AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT id, concat(to_char(k_timestamp, 'YYYY'), 'T', to_char(k_timestamp, 'HH24')) AS r FROM test_to_char.t1 ORDER BY k_timestamp;
SELECT id, to_char(a.k_timestamp, 'YYYY') AS y, (SELECT count(*) FROM test_to_char.t1 b WHERE to_char(b.k_timestamp, 'YYYY') = to_char(a.k_timestamp, 'YYYY')) AS c FROM test_to_char.t1 a ORDER BY a.k_timestamp;
SELECT id, to_char(k_timestamp, 'YYYY-MM-DD') AS d FROM test_to_char.t1 WHERE to_char(k_timestamp, 'YYYY') IN (SELECT DISTINCT to_char(k_timestamp, 'YYYY') FROM test_to_char.t1 WHERE to_char(k_timestamp, 'MM') = '02') ORDER BY k_timestamp;
SELECT id, e12 AS d FROM test_to_char.t1 a WHERE NOT EXISTS (SELECT 1 FROM test_to_char.t1 b WHERE b.id = a.id AND b.e12 IS NULL) ORDER BY k_timestamp;
SELECT y, c FROM (SELECT to_char(k_timestamp, 'YYYY') AS y, count(*) AS c FROM test_to_char.t1 GROUP BY to_char(k_timestamp, 'YYYY')) s ORDER BY y;
SELECT to_char(k_timestamp, 'YYYY') AS y, count(*) AS c FROM test_to_char.t1 GROUP BY to_char(k_timestamp, 'YYYY') HAVING count(*) > (SELECT 1) ORDER BY y;
SELECT d FROM (SELECT d FROM (SELECT to_char(k_timestamp, 'YYYY-MM-DD') AS d FROM test_to_char.t1) s1 WHERE d LIKE '20%') s2 ORDER BY d;
SELECT to_char((SELECT max(cast(e12 as timestamp)) FROM test_to_char.t1), 'YYYY-MM-DD') AS r;
SELECT id, to_char(k_timestamp, 'YYYY-MM') AS ym FROM test_to_char.t1 a WHERE EXISTS (SELECT 1 FROM test_to_char.t1 b WHERE to_char(b.k_timestamp, 'MM') = to_char(a.k_timestamp, 'MM') AND b.e12 IS NOT NULL) ORDER BY k_timestamp;
SELECT id, to_char(e7, 'YYYY-MM-DD') AS d FROM test_to_char.t1 WHERE e7 IN (SELECT e7 FROM test_to_char.t1 WHERE e13 IS NOT NULL) ORDER BY k_timestamp;
SELECT id, to_char(k_timestamp, 'YYYY-MM-DD') AS d FROM test_to_char.t1 WHERE k_timestamp > ANY (SELECT k_timestamp FROM test_to_char.t1 WHERE e7 IS NULL) ORDER BY k_timestamp;
SELECT id, to_char(k_timestamp, 'YYYY-MM-DD') AS d FROM test_to_char.t1 WHERE k_timestamp < ALL (SELECT k_timestamp FROM test_to_char.t1 WHERE e7 IS NULL) ORDER BY k_timestamp;
SELECT to_char(k_timestamp, 'YYYY-MM-DD') AS d FROM test_to_char.t1 WHERE k_timestamp = (SELECT min(k_timestamp) FROM test_to_char.t1) UNION ALL SELECT to_char(k_timestamp, 'YYYY-MM-DD') FROM test_to_char.t1 WHERE k_timestamp = (SELECT max(k_timestamp) FROM test_to_char.t1) ORDER BY d;
SELECT count(DISTINCT to_char(k_timestamp, 'YYYY-MM')) AS c FROM test_to_char.t1;
SELECT id, to_char(k_timestamp, 'YYYY') AS y FROM test_to_char.t1 a WHERE EXISTS (SELECT 1 FROM test_to_char.t1 b WHERE to_char(b.k_timestamp, 'YYYY') = to_char(a.k_timestamp, 'YYYY') AND b.e7 IS NULL) ORDER BY k_timestamp;


SELECT to_char(tp, 'YYYY-MM-DD HH24:MI:SS.MS') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(tp, 'YYYY-MM-DD HH24:MI:SS.US') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(e8, 'YYYY-MM-DD') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(e8, 'YYYY/MM/DD DDD IW') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(e8, 'HH24:MI:SS.MS') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(e8, 'DAY DD MONTH YYYY') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(cast(e8 as timestamp), 'YYYY-MM-DD HH24:MI:SS') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(cast(tp as date), 'YYYY-MM-DD') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SET timezone=8;
SELECT to_char(cast(tp as date), 'YYYY-MM-DD') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SET timezone=0;
SET timezone=-5;
SELECT to_char(cast(tp as date), 'YYYY-MM-DD') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SET timezone=0;
SELECT to_char(cast(e7 as date), 'YYYY-MM-DD') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(e7, 'YYYY-MM-DD HH24:MI:SS') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(e8 + INTERVAL '1 day', 'YYYY-MM-DD') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(e8 - INTERVAL '1 month', 'YYYY-MM-DD') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(tp + INTERVAL '1 month', 'YYYY-MM-DD HH24:MI:SS') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SET timezone=8;
SELECT to_char(tp + INTERVAL '1 hour', 'YYYY-MM-DD HH24:MI') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SET timezone=0;
SELECT to_char(date_trunc('month', tp), 'YYYY-MM-DD HH24:MI:SS') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SET timezone=8;
SELECT to_char(date_trunc('day', tp), 'YYYY-MM-DD HH24:MI:SS') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SET timezone=0;
SELECT to_char(date_trunc('week', tp), 'YYYY-MM-DD') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(date '2021-03-01', 'YYYY-MM-DD DDD IW') AS r;
SELECT to_char(timestamp '2004-02-29 23:59:59.999', 'YYYY-MM-DD HH24:MI:SS.MS DDD') AS r;
SELECT to_char(timestamptz '2021-03-01 12:00:00+08', 'YYYY-MM-DD HH24:MI:SS TZH') AS r;
SELECT to_char(tp, 'YYYY') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(tp, 'YY') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(tp, 'MM') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(tp, 'DD') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(tp, 'HH24') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(tp, 'HH12') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(tp, 'MI') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(tp, 'SS') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(tp, 'MS') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(tp, 'US') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(tp, 'NS') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(tp, 'DDD') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(tp, 'IW') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(tp, 'WW') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(tp, 'W') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(tp, 'ID') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(tp, 'DAY') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(tp, 'MONTH') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(tp, 'MON') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(tp, 'DY') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(tp, 'SSSSS') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(tp, 'AM') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(tp, 'TZH') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(tp, 'TZ') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(e7, 'YYYY') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(e7, 'MM') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(e7, 'DD') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(e7, 'HH24') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(e7, 'MI') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(e7, 'SS') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(e7, 'MS') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(e7, 'US') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(e7, 'DDD') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(e7, 'IW') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(e7, 'DAY') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(e7, 'SSSSS') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(e8, 'YYYY') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(e8, 'MM') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(e8, 'DD') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(e8, 'DDD') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(e8, 'IW') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(e8, 'WW') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(e8, 'W') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(e8, 'ID') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(e8, 'DAY') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(e8, 'MON') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(e8, 'MONTH') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(e8, 'HH24') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(e8, 'MI') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(e8, 'SS') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(e8, 'MS') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(e8, 'AM') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(tp, 'YYYY-MM-DD HH24:MI:SS.MS TZH') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(tp, 'DAY, DD MONTH YYYY') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(e7, 'YYYY年MM月DD日 HH24时MI分SS秒') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(e8, 'YYYY-MM-DD DAY IW') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(e8, 'DD.MM.YYYY') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT id, to_char(e8, 'YYYY-MM-DD') AS d FROM test_to_char_rel.t1 WHERE to_char(e8, 'YYYY') = '2008' ORDER BY tp;
SELECT to_char(e8, 'YYYY') AS y, count(*) AS c FROM test_to_char_rel.t1 WHERE e8 IS NOT NULL GROUP BY to_char(e8, 'YYYY') ORDER BY y;
SELECT to_char(e8, 'YYYY') AS y, count(*) AS c FROM test_to_char_rel.t1 WHERE e8 IS NOT NULL GROUP BY to_char(e8, 'YYYY') HAVING count(*) > 1 ORDER BY y;
SELECT id, to_char(tp, 'YYYY-MM-DD HH24:MI:SS.MS') AS d FROM test_to_char_rel.t1 ORDER BY to_char(tp, 'YYYY-MM-DD HH24:MI:SS.MS') DESC;
SELECT DISTINCT to_char(e8, 'MM') AS m FROM test_to_char_rel.t1 WHERE e8 IS NOT NULL ORDER BY m;
SELECT length(to_char(e8, 'YYYY-MM-DD')) AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT id, to_char(tp, 'YYYY') || '-' || to_char(e8, 'MON') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT count(DISTINCT to_char(e8, 'MM')) AS c FROM test_to_char_rel.t1;
SELECT to_char(e8, 'YYYY-MM-DD') AS r FROM test_to_char_rel.t1 WHERE e8 IS NULL;
SELECT id, to_char(e8, 'YYYY-MM-DD') AS d FROM test_to_char_rel.t1 WHERE to_char(e8, 'YYYY') IN (SELECT to_char(e8, 'YYYY') FROM test_to_char_rel.t1 WHERE to_char(e8, 'MM') = '02' AND to_char(e8, 'DD') = '29') ORDER BY tp;
SELECT id, to_char(e8, 'YYYY') AS y, (SELECT count(*) FROM test_to_char_rel.t1 b WHERE to_char(b.e8, 'YYYY') = to_char(a.e8, 'YYYY')) AS c FROM test_to_char_rel.t1 a ORDER BY tp;
SELECT to_char((SELECT max(e8) FROM test_to_char_rel.t1), 'YYYY-MM-DD') AS r;
SELECT y, c FROM (SELECT to_char(e8, 'YYYY') AS y, count(*) AS c FROM test_to_char_rel.t1 WHERE e8 IS NOT NULL GROUP BY to_char(e8, 'YYYY')) s ORDER BY y;
SELECT to_char(cast(e9 as timestamp), 'YYYY-MM-DD HH24:MI:SS') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(cast(e10 as timestamp), 'YYYY-MM-DD HH24:MI:SS.MS') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(e1, 'YYYY') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(e2, 'YYYY') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(e3, 'YYYY') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(e4, 'YYYY') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(e5, 'YYYY') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(e6, 'YYYY') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(e9, 'YYYY') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(e12, 'YYYY') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(e10, 'YYYY') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(e15, 'YYYY') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(e13, 'YYYY') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(e16, 'YYYY') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(e14, 'YYYY') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(e17, 'YYYY') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SELECT to_char(e18, 'YYYY') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SET timezone=8;
SELECT to_char(tp, 'YYYY-MM-DD HH24:MI:SS TZH TZ') AS r FROM test_to_char_rel.t1 ORDER BY tp;
SET timezone=0;

drop database test_to_char cascade;
drop database test_to_char_rel cascade;
