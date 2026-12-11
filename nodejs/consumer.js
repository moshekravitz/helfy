const { Kafka } = require('kafkajs')
const client = require('@prometheus-io/client');
const express = require('express')

const counter = new client.Counter({
  name: 'cdc_changes',
  help: 'changes in the mysql db',
  labelNames: ['table', 'operation'],
});

const kafka = new Kafka({
  clientId: 'helfy-consumer',
  brokers: ['kafka:9092'],
})

const consumer = kafka.consumer({ groupId: 'helfy-group' })

const run = async () => {
    await consumer.connect()
    await consumer.subscribe({ topics: ['helfy.helfy_db.tickets', 'helfy.helfy_db.comments'], fromBeginning: true })

    await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
        if (!message.value) return
        const { payload } = JSON.parse(message.value.toString())
        const table = payload.source.table
        const operation = payload.op

        console.log(JSON.stringify({
            timestamp: new Date(payload.ts_ms).toISOString(),
            table,
            operation,
            before: payload.before,
            after: payload.after,
            topic,
            partition,
        }))
        counter.inc({table, operation});
    },
    })
}

const app = express()

app.get('/metrics', async (req, res) => {
    res.set('Content-Type', client.register.contentType)
    res.end(await client.register.metrics() )
})

app.listen(65530)
run().catch(console.error)