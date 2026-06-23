package edu.eci.arsw.eda;

import redis.clients.jedis.Jedis;
import redis.clients.jedis.StreamEntry;
import redis.clients.jedis.StreamEntryID;
import redis.clients.jedis.params.XReadGroupParams;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Consumidor pasivo de auditoría: guarda cada TransferenciaCreada en un log
 * interno y confirma el procesamiento con XACK.
 * Corresponde a la actividad sugerida del slide 10: agregar "auditoria-group".
 */
public class AuditoriaConsumer {

    private static final String CONSUMER_NAME = "consumidor-auditoria-1";
    private final List<String> logAuditoria = new ArrayList<>();

    public void procesarEventos() {
        try (Jedis jedis = RedisConfig.getJedis()) {
            Map<String, StreamEntryID> streams = Map.of(RedisConfig.STREAM, StreamEntryID.UNRECEIVED_ENTRY);
            List<Map.Entry<String, List<StreamEntry>>> respuesta = jedis.xreadGroup(
                    RedisConfig.AUDITORIA_GROUP,
                    CONSUMER_NAME,
                    XReadGroupParams.xReadGroupParams().count(10).block(2000),
                    streams
            );

            if (respuesta == null || respuesta.isEmpty()) {
                System.out.println("[AUDITORIA] Sin eventos nuevos.");
                return;
            }

            for (Map.Entry<String, List<StreamEntry>> entry : respuesta) {
                for (StreamEntry streamEntry : entry.getValue()) {
                    Map<String, String> fields = streamEntry.getFields();
                    String registro = String.format("AUDITORIA | ID:%s | Evento:%s | De:%s -> A:%s | Monto:%.0f %s | Timestamp:%s",
                            streamEntry.getID(),
                            fields.get("eventType"),
                            fields.get("from"),
                            fields.get("to"),
                            Double.parseDouble(fields.get("amount")),
                            fields.get("currency"),
                            fields.get("createdAt"));

                    logAuditoria.add(registro);
                    System.out.println("[AUDITORIA] Evento registrado: " + registro);

                    jedis.xack(RedisConfig.STREAM, RedisConfig.AUDITORIA_GROUP, streamEntry.getID());
                    System.out.println("[AUDITORIA] ACK enviado para: " + streamEntry.getID());
                }
            }
        }
    }

    public void mostrarLog() {
        System.out.println("\n========== LOG DE AUDITORIA ==========");
        if (logAuditoria.isEmpty()) {
            System.out.println("(Sin registros aún)");
        } else {
            logAuditoria.forEach(r -> System.out.println("  " + r));
        }
        System.out.println("======================================\n");
    }
}
