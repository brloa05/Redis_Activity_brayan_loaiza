package edu.eci.arsw.eda;

import redis.clients.jedis.Jedis;
import redis.clients.jedis.StreamEntry;
import redis.clients.jedis.StreamEntryID;
import redis.clients.jedis.params.XReadGroupParams;

import java.util.List;
import java.util.Map;

/**
 * Simula la caída de un consumidor ANTES de enviar XACK.
 * Demuestra que el evento queda en estado "pendiente" (PEL - Pending Entry List)
 * y puede ser reclamado por otro consumidor.
 * Actividad sugerida del slide 10.
 */
public class SimulacionFallo {

    private static final String CONSUMER_CAIDO = "consumidor-fraude-caido";
    private static final String CONSUMER_RESCATE = "consumidor-fraude-rescate";

    public void simularCaidaAntesDeACK() {
        System.out.println("\n====== SIMULACION: CONSUMIDOR CAE ANTES DEL ACK ======");

        StreamEntryID idPendiente = leerSinACK();

        if (idPendiente == null) {
            System.out.println("[SIMULACION] No había eventos nuevos para simular la caída.");
            return;
        }

        mostrarPendientes();
        reclamarYProcesar(idPendiente);
        mostrarPendientes();

        System.out.println("====== FIN DE SIMULACION ======\n");
    }

    private StreamEntryID leerSinACK() {
        try (Jedis jedis = RedisConfig.getJedis()) {
            Map<String, StreamEntryID> streams = Map.of(RedisConfig.STREAM, StreamEntryID.UNRECEIVED_ENTRY);
            List<Map.Entry<String, List<StreamEntry>>> respuesta = jedis.xreadGroup(
                    RedisConfig.FRAUDE_GROUP,
                    CONSUMER_CAIDO,
                    XReadGroupParams.xReadGroupParams().count(1).block(2000),
                    streams
            );

            if (respuesta == null || respuesta.isEmpty()) {
                return null;
            }

            for (Map.Entry<String, List<StreamEntry>> entry : respuesta) {
                for (StreamEntry streamEntry : entry.getValue()) {
                    System.out.printf("[CONSUMIDOR-CAIDO] Leyó evento %s pero... FALLO ANTES DEL ACK!%n",
                            streamEntry.getID());
                    return streamEntry.getID();
                }
            }
        }
        return null;
    }

    private void mostrarPendientes() {
        try (Jedis jedis = RedisConfig.getJedis()) {
            var pendientes = jedis.xpending(RedisConfig.STREAM, RedisConfig.FRAUDE_GROUP,
                    redis.clients.jedis.params.XPendingParams.xPendingParams()
                            .start(StreamEntryID.MINIMUM_ID)
                            .end(StreamEntryID.MAXIMUM_ID)
                            .count(10));

            System.out.println("[PENDIENTES] Mensajes pendientes en fraude-group: " + pendientes.size());
            for (var p : pendientes) {
                System.out.printf("  -> ID: %s | Consumidor: %s | Tiempo sin ACK: %d ms | Reintentos: %d%n",
                        p.getID(),
                        p.getConsumerName(),
                        p.getIdleTime(),
                        p.getDeliveredTimes());
            }
        }
    }

    private void reclamarYProcesar(StreamEntryID idPendiente) {
        try (Jedis jedis = RedisConfig.getJedis()) {
            System.out.printf("[RESCATE] Consumidor '%s' reclama el mensaje pendiente %s con XCLAIM...%n",
                    CONSUMER_RESCATE, idPendiente);

            List<StreamEntry> reclamados = jedis.xclaim(
                    RedisConfig.STREAM,
                    RedisConfig.FRAUDE_GROUP,
                    CONSUMER_RESCATE,
                    0,
                    idPendiente
            );

            for (StreamEntry entry : reclamados) {
                System.out.printf("[RESCATE] Reprocesando evento %s | transferId: %s%n",
                        entry.getID(), entry.getFields().get("transferId"));

                jedis.xack(RedisConfig.STREAM, RedisConfig.FRAUDE_GROUP, entry.getID());
                System.out.println("[RESCATE] ACK enviado correctamente.");
            }
        }
    }
}
