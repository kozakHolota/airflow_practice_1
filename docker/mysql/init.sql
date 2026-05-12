-- Grant full privileges so DAGs can CREATE DATABASE and tables at runtime
GRANT ALL PRIVILEGES ON *.* TO 'olympic_user'@'%';
FLUSH PRIVILEGES;
