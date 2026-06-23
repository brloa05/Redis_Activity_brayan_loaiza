package edu.eci.arsw.eda;

import redis.clients.jedis.Jedis;
import redis.clients.jedis.resps.StreamEntry;
import redis.clients.jedis.StreamEntryID;
import redis.clients.jedis.params.XReadGroupParams;

import java.util.List;
import java.util.Map;

public class NotificacionConsumer {

    private static final String CONSUMER_NAME = "consumidor-notif-1";

    public void procesarEventos() {
        try (Jedis jedis = RedisConfig.getJedis()) {
            Map<String, StreamEntryID> streams = Map.of(RedisConfig.STREAM, StreamEntryID.UNRECEIVED_ENTRY);
            List<Map.Entry<String, List<StreamEntry>>> respuesta = jedis.xreadGroup(
                    RedisConfig.NOTIF_GROUP,
                    CONSUMER_NAME,
                    XReadGroupParams.xReadGroupParams().count(10).block(2000),
                    streams
            );

            if (respuesta == null || respuesta.isEmpty()) {
                System.out.println("[NOTIFICACION] Sin eventos nuevos.");
                return;
            }

            for (Map.Entry<String, List<StreamEntry>> entry : respuesta) {
                for (StreamEntry streamEntry : entry.getValue()) {
                    Map<String, String> fields = streamEntry.getFields();
                    System.out.printf("[NOTIFICACION] Enviando alerta al usuario de cuenta %s -> Transferencia de %.0f %s completada.%n",
                            fields.get("from"),
                            Double.parseDouble(fields.get("amount")),
                            fields.get("currency"));

                    jedis.xack(RedisConfig.STREAM, RedisConfig.NOTIF_GROUP, streamEntry.getID());
                    System.out.println("[NOTIFICACION] ACK enviado para: " + streamEntry.getID());
                }
            }
        }
    }
}
