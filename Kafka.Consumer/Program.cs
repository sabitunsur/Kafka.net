using Confluent.Kafka;

string groupId = args.Length > 0 ? args[0] : "my-consumer-group"; 
var config = new ConsumerConfig()
{
    BootstrapServers = "localhost:9092",
    GroupId = groupId, //groupId : her oluşturulan consumer grubu için benzersiz bir kimlik sağlar. Aynı groupId'ye sahip birden fazla consumer varsa, Kafka bu consumer'lar arasında mesajları paylaştırır.
    AutoOffsetReset = AutoOffsetReset.Earliest, //AutoOffsetReset : Consumer'ın başlangıçta hangi konumdan mesajları okumaya başlayacağını belirler. Earliest, en eski mesajdan başlamasını sağlar.
    EnableAutoCommit = true //EnableAutoCommit : Consumer'ın mesajları otomatik olarak işaretlemesini sağlar. false olarak ayarlandığında, mesajlar manuel olarak işaretlenmelidir.
};

using var consumer = new ConsumerBuilder<string, string>(config).Build();

while (true)
{
    Console.WriteLine("Mesaj Bekleniyor...");
    consumer.Subscribe("test-topic");

    var result = consumer.Consume();
    Console.WriteLine($"Key: {result.Message.Key}, Value: {result.Message.Value}, Offset: {result.TopicPartitionOffset}");
}

/*
Aynı groupId → Consumer’lar bir consumer group oluşturur. Partition’lar bu consumer’lar arasında bölüştürülür. 
Yani aynı mesaj sadece bir consumer tarafından işlenir → load balancing sağlanır.

Farklı groupId → Her grup mesajı baştan alır. Yani aynı mesaj birden fazla kez işlenir. 
Bu senaryoda paralel işleme olur ama yük paylaşımı değil, kopya tüketim gerçekleşir. Loglama veya farklı işleme senaryolarında kullanılabilir.

 */