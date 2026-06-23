package edu.eci.arsw.eda;

import redis.clients.jedis.Jedis;
import redis.clients.jedis.resps.StreamEntry;
import redis.clients.jedis.StreamEntryID;
import redis.clients.jedis.params.XReadGroupParams;

import java.util.List;
import java.util.Map;

public class FraudeConsumer {

    private static final String CONSUMER_NAME = "consumidor-fraude-1";

    public void procesarEventos() {
        try (Jedis jedis = RedisConfig.getJedis()) {
            Map<String, StreamEntryID> streams = Map.of(RedisConfig.STREAM, StreamEntryID.UNRECEIVED_ENTRY);
            List<Map.Entry<String, List<StreamEntry>>> respuesta = jedis.xreadGroup(
                    RedisConfig.FRAUDE_GROUP,
                    CONSUMER_NAME,
                    XReadGroupParams.xReadGroupParams().count(10).block(2000),
                    streams
            );

            if (respuesta == null || respuesta.isEmpty()) {
                System.out.println("[FRAUDE] Sin eventos nuevos.");
                return;
            }

            for (Map.Entry<String, List<StreamEntry>> entry : respuesta) {
                for (StreamEntry streamEntry : entry.getValue()) {
                    String monto = streamEntry.getFields().get("amount");
                    double monto_d = Double.parseDouble(monto);

                    System.out.printf("[FRAUDE] Revisando transferencia %s | Monto: %.0f | %s%n",
                            streamEntry.getFields().get("transferId"),
                            monto_d,
                            monto_d > 500000 ? "ALERTA: Monto alto, revisión manual" : "OK");

                    jedis.xack(RedisConfig.STREAM, RedisConfig.FRAUDE_GROUP, streamEntry.getID());
                    System.out.println("[FRAUDE] ACK enviado para: " + streamEntry.getID());
                }
            }
        }
    }
}
