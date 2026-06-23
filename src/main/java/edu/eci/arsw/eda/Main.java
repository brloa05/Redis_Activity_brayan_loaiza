package edu.eci.arsw.eda;

public class Main {

    public static void main(String[] args) throws InterruptedException {
        System.out.println("==============================================");
        System.out.println("  EDA + Redis Streams - Actividad ARSW 2026i");
        System.out.println("==============================================\n");


        System.out.println("--- PASO 1: Inicializando stream y grupos ---");
        RedisConfig.crearStreamYGrupos();

        System.out.println("\n--- PASO 2: Publicando eventos (XADD) ---");
        TransferenciaProducer productor = new TransferenciaProducer();
        productor.publicarTransferencia("cta-101", "cta-202", 150000, "COP");
        productor.publicarTransferencia("cta-303", "cta-404", 750000, "COP");
        productor.publicarTransferencia("cta-505", "cta-606", 50000, "COP");

        Thread.sleep(500);

        System.out.println("\n--- PASO 3: Simulacion de caída de consumidor ---");
        SimulacionFallo simulacion = new SimulacionFallo();
        simulacion.simularCaidaAntesDeACK();

        Thread.sleep(500);

        System.out.println("--- PASO 4: Consumidores procesando eventos (XREADGROUP + XACK) ---");

        System.out.println("\n[fraude-group]");
        FraudeConsumer fraude = new FraudeConsumer();
        fraude.procesarEventos();

        System.out.println("\n[notif-group]");
        NotificacionConsumer notificacion = new NotificacionConsumer();
        notificacion.procesarEventos();

        System.out.println("\n[auditoria-group] <-- NUEVO (Actividad sugerida slide 10)");
        AuditoriaConsumer auditoria = new AuditoriaConsumer();
        auditoria.procesarEventos();
        auditoria.mostrarLog();

        System.out.println("==============================================");
        System.out.println("  Demo completado.");
        System.out.println("==============================================");
    }
}
