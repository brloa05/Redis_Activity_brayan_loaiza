package edu.eci.arsw.eda;

import redis.clients.jedis.Jedis;
import redis.clients.jedis.StreamEntryID;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

public class TransferenciaProducer {

    public StreamEntryID publicarTransferencia(String from, String to, double amount, String currency) {
        try (Jedis jedis = RedisConfig.getJedis()) {
            String eventId = "evt-" + UUID.randomUUID().toString().substring(0, 8);
            String transferId = "tr-" + UUID.randomUUID().toString().substring(0, 8);

            Map<String, String> evento = new HashMap<>();
            evento.put("eventType", "TransferenciaCreada");
            evento.put("eventId", eventId);
            evento.put("transferId", transferId);
            evento.put("from", from);
            evento.put("to", to);
            evento.put("amount", String.valueOf(amount));
            evento.put("currency", currency);
            evento.put("createdAt", Instant.now().toString());

            StreamEntryID id = jedis.xadd(RedisConfig.STREAM, StreamEntryID.NEW_ENTRY, evento);

            System.out.printf("[PRODUCTOR] TransferenciaCreada publicada -> ID: %s | %s -> %s | %.0f %s%n",
                    id, from, to, amount, currency);

            return id;
        }
    }
}
