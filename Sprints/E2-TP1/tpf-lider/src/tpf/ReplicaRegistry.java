package tpf;

import java.util.*;
import java.util.function.BiConsumer;

/**
 * Estado em memória das réplicas conhecidas pelo líder.
 * LeaderBot chama-o a partir de callbacks WebSocket, processamento de ACK,
 * scheduler de estados e timeouts de colocação. Os métodos sincronizados
 * protegem a tabela e as operações de seleção/reserva.
 * além de tratar os estados das replicas consoante os hearbeats, tambem trata a parte de seleção das replicas para envio da mensagem store de um chunk, tratar diminuição do espaço de reservados e aumento de usados quando da entrega do ACK, tratar eliminação do reservados quando o timeout dos 4 segundos do ACK passar e ser necessário uma segunda ronda, tambem trata as replicas que são removidas do ficheiro de replicas do lider
 */
public final class ReplicaRegistry {

    public static final class InfoReplica {
        public final String id;
        public final HeartbeatMonitor monitor;
        public long quota;
        public long usados;
        public long reservados;
        public boolean removida;

        public InfoReplica(String id, long agoraMs) {
            this.id = id;
            this.monitor = new HeartbeatMonitor(agoraMs);
        }

        public long livreEfetivo() {
            return Math.max(0L, quota - usados - reservados);
        }
    }

    private final Map<String, InfoReplica> replicas = new LinkedHashMap<>();
    private final Placement placement = new Placement(Wire.ALFA, Wire.MARGEM_BYTES);
    private final BiConsumer<String, String> eventLogger;

    public ReplicaRegistry(BiConsumer<String, String> eventLogger) {
        this.eventLogger = eventLogger;//guarda no ficheiro dos eventos do lider
    }

    public synchronized void registarOuAtualizar(String id) {//função chamada sempre que chega um pedido para registar uma nova replica, abrindo um monitor para essa replica
        replicas.computeIfAbsent(id, k -> new InfoReplica(k, System.currentTimeMillis())).removida = false;
    }

    public synchronized void removerReplica(String id) { //quando a replica é removida pelo comando replica-remover no discord
        InfoReplica info = replicas.get(id);
        if (info != null) {
            info.removida = true;
            info.reservados = 0;
        }
    }

    public synchronized void onHeartbeat(String id, long usados, long quota) {//para quando chega um heartbeat de 2 em 2 segundos
        long agora = System.currentTimeMillis();
        InfoReplica info = replicas.computeIfAbsent(id, k -> new InfoReplica(k, agora));// o computeIfAbsent serve para quando chega um heartbeat de uma replica (que ja passou pelo processo de registo com desafio-resposta usando o ED25519 para o lider registar essa nova replica no seu ficheiro de replicas)
        if (info.removida) return;

        HeartbeatMonitor.Estado antigo = info.monitor.getEstado(); //obtem o estado antigo para os logs, caso ele tenha mudado de morto para vivo ou suspeito para vivo
        info.monitor.registarHeartbeat(agora); //atualiza o tempo do ultimo heartbeat para o atual
        // Cada heartbeat substitui a ocupação reportada anteriormente.
        info.usados = usados;
        info.quota = quota;

        if (antigo != HeartbeatMonitor.Estado.VIVA) {
            eventLogger.accept("ESTADO", id + " " + antigo + " -> VIVA");
        }
    }

    public synchronized void atualizarEstados(long agora) {//para qualquer outro estado que nao seja virar vivo, ja que isso esta no onHeartbeat. Serve para o ficheiro de eventos do lider
        for (InfoReplica info : replicas.values()) {
            if (info.removida) continue;
            HeartbeatMonitor.Estado antigo = info.monitor.getEstado();
            HeartbeatMonitor.Estado novo = info.monitor.avaliar(agora);
            if (antigo != novo) {
                eventLogger.accept("ESTADO", info.id + " " + antigo + " -> " + novo);
            }
        }
    }

    /**
     * Escolhe até 'count' réplicas e soma imediatamente 'tamanho' aos reservados de cada escolhida,
     * tudo dentro da mesma secção sincronizada para impedir ultrapassagem de quota concorrente.
     * serve para a parte do lider selecionar os R replicas para onde vai esse chunk
     */
    public synchronized List<String> reserveAndChoose(String chunkId, long tamanho, int count, Set<String> exclude) {
        if (Wire.FALHA1_RESERVA) {
            List<String> todas = new ArrayList<>();
            for (InfoReplica info : replicas.values()) {
                if (!info.removida && info.monitor.getEstado() != HeartbeatMonitor.Estado.MORTA
                        && (exclude == null || !exclude.contains(info.id))) todas.add(info.id);
            }
            Collections.sort(todas);
            if (todas.size() > count) todas = todas.subList(0, count);
            return todas;
        }
        List<Placement.Candidate> candidatos = new ArrayList<>();
        for (InfoReplica info : replicas.values()) {
            if (info.removida) continue;
            if (info.monitor.getEstado() != HeartbeatMonitor.Estado.MORTA) {
                candidatos.add(new Placement.Candidate(info.id, info.livreEfetivo()));//livre efeitvo é o esaço livre que tem essa replica
            }
        }

        List<String> escolhidas = placement.choose(chunkId, tamanho, count, candidatos, exclude);
        for (String id : escolhidas) {
            InfoReplica info = replicas.get(id);
            if (info != null) {
                info.reservados += tamanho;
            }
        }
        return escolhidas;
    }

    /**
     * Chamado quando chega um ACK válido: converte a reserva em espaço usado.
     */
    public synchronized void confirmarReserva(String replicaId, long tamanho) {
        InfoReplica info = replicas.get(replicaId);
        if (info != null) {
            // Atualiza a vista de espaço antes do próximo heartbeat.
            info.reservados = Math.max(0L, info.reservados - tamanho);//o espaço reservado desse chunk vai ser retirado aos reservados
            info.usados += tamanho; //adicionando no usados
            // mesmo com esta alteração, o espaço livre mantem-se o mesmo porque é quota-reservados-usados
        }
    }

    /**
     * Chamado quando expira o prazo ACK_TIMEOUT_MS sem confirmação.
     */
    public synchronized void libertar(String replicaId, long tamanho) {
        InfoReplica info = replicas.get(replicaId);
        if (info != null) {
            info.reservados = Math.max(0L, info.reservados - tamanho);
        }
    }

    public synchronized List<InfoReplica> snapshot() { // snapshot para logs e saber quais as replicas vivas
        List<InfoReplica> copy = new ArrayList<>();
        for (InfoReplica r : replicas.values()) {
            if (!r.removida) copy.add(r);
        }
        return copy;
    }

    /**
     * Devolve o estado atual da réplica (VIVA, SUSPEITA ou MORTA; MORTA se desconhecida).
     * Onde é utilizado: Catalog.copiasNaoMortas(), Reconciler.desafiarPosse() e onInventario().
     */
    public synchronized HeartbeatMonitor.Estado estado(String id) {
        InfoReplica info = replicas.get(id);
        return info == null ? HeartbeatMonitor.Estado.MORTA : info.monitor.getEstado();
    }

    /** Devolve uma cópia do mapa de réplicas ativas indexado por ID. */
    public synchronized Map<String, InfoReplica> copiaSnapshot() {
        Map<String, InfoReplica> copia = new LinkedHashMap<>();
        for (InfoReplica r : replicas.values()) {
            if (!r.removida) copia.put(r.id, r);
        }
        return copia;
    }
}