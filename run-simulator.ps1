param(
    [string]$BootstrapServers = "localhost:9092",
    [string]$Topic = "ods_user_behavior",
    [int]$EventsPerSecond = 30
)

mvn "-Dmaven.repo.local=.m2/repository" -DskipTests package
java -cp "target/flink-ecommerce-realtime-warehouse-1.0.0.jar" `
  com.resume.realtime.simulator.EcommerceEventSimulator `
  --bootstrap-servers $BootstrapServers `
  --topic $Topic `
  --eps $EventsPerSecond
