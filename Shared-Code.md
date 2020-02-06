app.java
=======

static void runConsumer() {
		List<String> topicList = new ArrayList<String>();
		topicList.add(IKafkaConstants.TOPIC_NAME_FR);
		topicList.add(IKafkaConstants.TOPIC_NAME_UK);
		
		topicList.forEach(topicName -> {
			Consumer<Long, CustomObject> consumer = ConsumerCreator.createConsumer(topicName);
	
			int noMessageToFetch = 0;
	
			while (true) {
				final ConsumerRecords<Long, CustomObject> consumerRecords = consumer.poll(1000);
				if (consumerRecords.count() == 0) {
					noMessageToFetch++;
					if (noMessageToFetch > IKafkaConstants.MAX_NO_MESSAGE_FOUND_COUNT)
						break;
					else
						continue;
				}
				Map stockPriceMap = new HashMap<Integer, Double>();
				consumerRecords.forEach(record -> {
					
					Double price = (Double)stockPriceMap.get(record.value().getStockCode());
					if(price!=null) {
						stockPriceMap.put(record.value().getStockCode(), price + record.value().getQuantity()+record.value().getUnitPrice());
					}else {
						stockPriceMap.put(record.value().getStockCode(), record.value().getQuantity()+record.value().getUnitPrice());
					}
					
				});
				
				System.out.println("Country       StockCode        Price");
				stockPriceMap.forEach((k,v)->{
					System.out.println(topicName+"       "+k+"       "+v);
				});
				
				consumer.commitAsync();
			}
			consumer.close();
		});
	}

IIfkaConstent
=============
public interface IKafkaConstants {
	public static String KAFKA_BROKERS = "localhost:9092";
	
	public static Integer MESSAGE_COUNT=100;
	
	public static String CLIENT_ID="client1";
	
	public static String TOPIC_NAME_UK="uk";
	
	public static String GROUP_ID_CONFIG="consumerGroup1";
	
	public static String TOPIC_NAME_FR="france";
	
	public static Integer MAX_NO_MESSAGE_FOUND_COUNT=100;
	
	public static String OFFSET_RESET_LATEST="latest";
	
	public static String OFFSET_RESET_EARLIER="earliest";
	
	public static Integer MAX_POLL_RECORDS=1;
}


ConsumerCreator
===============
public static Consumer<Long, CustomObject> createConsumer(String topicName) {
		final Properties props = new Properties();
		props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, IKafkaConstants.KAFKA_BROKERS);
		props.put(ConsumerConfig.GROUP_ID_CONFIG, IKafkaConstants.GROUP_ID_CONFIG);
		props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, LongDeserializer.class.getName());
		//props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
		//props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, CustomDeserializer.class.getName());
		props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, AvroDeserializer.class.getName());
		props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, IKafkaConstants.MAX_POLL_RECORDS);
		props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
		props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, IKafkaConstants.OFFSET_RESET_EARLIER);

		final Consumer<Long, CustomObject> consumer = new KafkaConsumer<>(props);
		consumer.subscribe(Collections.singletonList(topicName));
		return consumer;
	}