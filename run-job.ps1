param(
    [string]$BootstrapServers = "localhost:9092",
    [string]$BehaviorTopic = "ods_user_behavior",
    [string]$StarRocksUrl = "jdbc:mysql://localhost:9030/ecommerce_ads?useSSL=false&serverTimezone=Asia/Shanghai",
    [string]$JdbcUser = "root",
    [string]$JdbcPassword = "",
    [int]$Parallelism = 2
)

mvn "-Dmaven.repo.local=.m2/repository" -DskipTests package
java -cp "target/flink-ecommerce-realtime-warehouse-1.0.0.jar" `
  com.resume.realtime.job.EcommerceRealtimeWarehouseJob `
  --bootstrap-servers $BootstrapServers `
  --behavior-topic $BehaviorTopic `
  --starrocks-url $StarRocksUrl `
  --jdbc-user $JdbcUser `
  --jdbc-password $JdbcPassword `
  --parallelism $Parallelism
