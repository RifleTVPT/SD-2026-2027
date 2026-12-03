package tpf;

/**
 * Mantém o último heartbeat e o estado temporal de uma réplica.
 * ReplicaRegistry chama estes métodos a partir das callbacks de heartbeat e
 * do scheduler que atualiza os estados; os campos são protegidos por synchronized.
 */
public final class HeartbeatMonitor {

    public enum Estado {
        VIVA, SUSPEITA, MORTA
    }

    private Estado estado = Estado.VIVA;
    private long ultimoHbMs;

    public HeartbeatMonitor(long agoraMs) {
        this.ultimoHbMs = agoraMs;
    }

    public synchronized void registarHeartbeat(long agoraMs) {
        this.ultimoHbMs = agoraMs;
        this.estado = Estado.VIVA;
    }

    /**
     * Avalia o tempo decorrido desde o último heartbeat e devolve o novo estado.
     */
    public synchronized Estado avaliar(long agoraMs) {
        long semHb = agoraMs - ultimoHbMs;
        // O limiar MORTA tem precedência porque é o estado mais antigo dos dois.
        if (semHb >= Wire.MORTA_MS) {
            estado = Estado.MORTA;
        } else if (semHb >= Wire.SUSPEITA_MS) {
            estado = Estado.SUSPEITA;
        } else {
            estado = Estado.VIVA;
        }
        return estado;
    }

    public synchronized Estado getEstado() {
        return estado;
    }

    public synchronized long getUltimoHbMs() {
        return ultimoHbMs;
    }
}