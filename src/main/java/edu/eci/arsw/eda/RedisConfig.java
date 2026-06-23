package edu.eci.arsw.eda;

import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;

public class RedisConfig {

    private static final String HOST = "localhost";
    private static final int PORT = 6379;

    public static final String STREAM = "banco.transferencias";
    public static final String FRAUDE_GROUP = "fraude-group";
    public static final String NOTIF_GROUP = "notif-group";
    public static final String AUDITORIA_GROUP = "auditoria-group";

    private static JedisPool pool;

    public static JedisPool getPool() {
        if (pool == null) {
            JedisPoolConfig config = new JedisPoolConfig();
            config.setMaxTotal(10);
            pool = new JedisPool(config, HOST, PORT);
        }
        return pool;
    }

    public static Jedis getJedis() {
        return getPool().getResource();
    }

    public static void crearStreamYGrupos() {
        try (Jedis jedis = getJedis()) {
            crearGrupo(jedis, FRAUDE_GROUP, true);
            crearGrupo(jedis, NOTIF_GROUP, false);
            crearGrupo(jedis, AUDITORIA_GROUP, false);
            System.out.println("[SETUP] Stream '" + STREAM + "' y grupos creados.");
        }
    }

    private static void crearGrupo(Jedis jedis, String group, boolean mkstream) {
        try {
            if (mkstream) {
                jedis.xgroupCreate(STREAM, group, redis.clients.jedis.StreamEntryID.LAST_ENTRY, true);
            } else {
                jedis.xgroupCreate(STREAM, group, redis.clients.jedis.StreamEntryID.LAST_ENTRY, false);
            }
            System.out.println("[SETUP] Grupo '" + group + "' creado.");
        } catch (Exception e) {
            System.out.println("[SETUP] Grupo '" + group + "' ya existe, continuando...");
        }
    }
}
