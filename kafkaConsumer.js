const {Kafka} = require('kafkajs') ;


const kafka = new Kafka({
    clientId: 'xrancher-1234',
    brokers: ['localhost:9092'],
})


const consumer = kafka.consumer({groupId : 'test-consumer'}) ;

const consumeEvents = async() => {
    try{
        await consumer.connect() ;
        console.log("🚀 ~ consumeEvents ~ consumer: -- connected")
        
        await consumer.subscribe({topic: 'test-topic-1', fromBeginning: true}) ;
        console.log("🚀 ~ consumeEvents ~ consumer: -- subscribed to :", "test-topic-1") ;

        await consumer.run({
            eachMessage: async ({ topic, partition, message }) => {
                console.log({
                    partition,
                    offset: message.offset,
                    value: message.value.toString(),
                })
            }
        })

    }catch(e){
        console.log('Error consuming messages',e) ;
    }


}

consumeEvents() ;