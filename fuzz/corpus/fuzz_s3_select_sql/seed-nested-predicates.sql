SELECT s.name, LOWER(s.department) FROM S3Object s WHERE (s.age >= 21 AND s.name LIKE 'A%') OR s.department IS NOT NULL LIMIT 10
