# Lab Spark image = tabulario/spark-iceberg + the Hadoop S3A connector.
# S3A (hadoop-aws) is what Spark uses for plain s3a:// reads/writes (landing zone, DistCp) and what Iceberg's
# Hadoop-based procedures (remove_orphan_files, add_files) use to list/write files in MinIO.
# hadoop-aws must match the image's Hadoop version (3.3.4 for Spark 3.5.x).
FROM tabulario/spark-iceberg:3.5.5_1.8.1
ADD https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar /opt/spark/jars/
ADD https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar /opt/spark/jars/
