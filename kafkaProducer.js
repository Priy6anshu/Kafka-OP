const { randomInt } = require('crypto');
const { Kafka } = require('kafkajs')

const kafka = new Kafka({
    clientId : 'xrancher-1234',
    brokers : ['localhost:9092'],
})
console.log("🚀 kafka -- broker" , kafka) ;


const producer = kafka.producer()

const pushIntoBroker = async() => {
    try{
        await producer.connect() ;
        console.log("🚀 ~ pushIntoBroker ~ producer -- connected")
        setInterval( async () => {
            const orderDetails = {
                orderId : `${randomInt(10)}`,
                orderItem: `Bussiness Order`,
                Price: `'$'${randomInt(1000)}`,
                DateOfOrder: Date.now(),
            };
            console.log("🚀 ~ pushIntoBroker ~ producer -- orderDetails",orderDetails) ;

            await producer.send({
                topic: 'test-topic-1',
                messages: [{ value: JSON.stringify(orderDetails) }],
            }) ;
            console.log("🚀 ~ pushIntoBroker ~ producer -- send-message !") ;
        }
        ,15000)
    }catch(e){
        console.log('Got error while pushing to kafka broker',e) ;
    }
}

pushIntoBroker() ;

