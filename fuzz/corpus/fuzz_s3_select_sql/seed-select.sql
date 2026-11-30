SELECT s.name, s.age FROM S3Object s WHERE CAST(s.age AS INT) > 25 LIMIT 5
