package tpf;

import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.List;

/**
 * Constantes de protocolo, parâmetros de execução e codificação de mensagens (encode/decode).
 * Esta cópia é usada pelo tpf-lider; o projeto tpf-replica mantém a sua cópia correspondente.
 * No Sprint E2-04, inclui os parâmetros do Reconciler, Manifesto, Desafios de Posse,
 * propriedades de injeção de falhas (-Dtpf.falha1..6) e as classes de mensagens do protocolo.
 */
public final class Wire {
    /**
     * Limite, em bytes, do conteúdo em claro acumulado antes de selar um chunk.
     * Propriedade JVM: -Dtpf.chunkMax=<bytes>.
     */
    public static final long CHUNK_MAX_BYTES = Long.parseLong(System.getProperty("tpf.chunkMax", "65536"));

    /**
     * Unidade de padding, em bytes, aplicada ao conteúdo antes da cifra.
     * Propriedade JVM: -Dtpf.pad=<bytes>.
     */
    public static final int PAD_BYTES = Integer.parseInt(System.getProperty("tpf.pad", "4096"));

    /**
     * Atraso, em milissegundos, para selagem temporizada do chunk aberto.
     * Propriedade JVM: -Dtpf.selagem=<ms>.
     */
    public static final long SELAGEM_MS = Long.parseLong(System.getProperty("tpf.selagem", "5000"));

    // Parâmetros de replicação e colocação do Sprint 3.

    /** Número pretendido de réplicas para cada chunk; propriedade JVM: -Dtpf.r=<n>. */
    public static final int R = Integer.getInteger("tpf.r", 3);
    public static volatile int R_ATUAL = R;

    /**
     * Parâmetro W da configuração do protocolo; propriedade JVM: -Dtpf.w=<n>.
     * O cálculo atual de durabilidade está em quorumDuravel() e usa W_MIN e R.
     */
    public static final int W = Integer.getInteger("tpf.w", 2);

    /**
     * Mínimo absoluto de ACKs usado no cálculo do quórum de durabilidade.
     * Propriedade JVM: -Dtpf.wMin=<n>.
     */
    public static final int W_MIN = Integer.getInteger("tpf.wMin", 2);

    /** Expoente usado na pontuação de colocação; propriedade JVM: -Dtpf.alfa=<valor>. */
    public static final double ALFA = Double.parseDouble(System.getProperty("tpf.alfa", "1.0"));

    /**
     * Espaço livre adicional exigido para considerar uma réplica elegível.
     * Propriedade JVM: -Dtpf.margem=<bytes>.
     */
    public static final long MARGEM_BYTES = Long.getLong("tpf.margem", 65536L);

    // Propriedades de heartbeat, autenticação e tentativas do Sprint 3.
    /** Intervalo entre heartbeats emitidos pela réplica, em milissegundos. */
    public static final long PERIODO_HB_MS = Long.getLong("tpf.periodo", 2000L);
    /** Tempo sem heartbeat a partir do qual a réplica passa a SUSPEITA, em milissegundos. */
    public static final long SUSPEITA_MS = Long.getLong("tpf.suspeita", 6000L);
    /** Tempo sem heartbeat a partir do qual a réplica passa a MORTA, em milissegundos. */
    public static final long MORTA_MS = Long.getLong("tpf.morta", 10000L);
    /** Validade de um token de registo, em milissegundos. */
    public static final long TOKEN_VALIDADE_MS = Long.getLong("tpf.tokenValidade", 600000L);
    /** Prazo de espera por ACK após envio de STORE, em milissegundos. */
    public static final long ACK_TIMEOUT_MS = Long.getLong("tpf.ackTimeout", 4000L);
    /** Máximo de rondas de colocação para um chunk. */
    public static final int MAX_RONDAS = Integer.getInteger("tpf.maxRondas", 3);

    // Parâmetros de reconciliação, manifesto, desafios de posse e falhas injetadas (Sprint E2-04).
    /** Período entre rondas do Reconciler, em milissegundos (-Dtpf.reconciliacao). */
    public static final long RECONCILIACAO_MS = Long.getLong("tpf.reconciliacao", 5000L);
    /** Intervalo periódico máximo para publicação do manifesto cifrado (-Dtpf.manifesto). */
    public static final long MANIFESTO_MS = Long.getLong("tpf.manifesto", 15000L);
    /** Tempo de espera por manifestos das réplicas na recuperação total (-Dtpf.esperaManifesto). */
    public static final long ESPERA_MANIFESTO_MS = Long.getLong("tpf.esperaManifesto", 10000L);
    /** Número máximo de chunks reparados por ronda do Reconciler (-Dtpf.reparacoes). */
    public static final int REPARACOES_POR_RONDA = Integer.getInteger("tpf.reparacoes", 20);
    /** Número de desafios de posse pré-calculados por chunk no momento da selagem. */
    public static final int DESAFIOS_POR_CHUNK = 8;
    /** Tamanho em bytes de cada intervalo aleatório usado nos desafios de posse. */
    public static final int DESAFIO_BYTES = 1024;
    /** Flags de injeção de falhas para os ensaios de validação (-Dtpf.falha1..6=true). */
    public static final boolean FALHA1_RESERVA = Boolean.getBoolean("tpf.falha1");
    public static final boolean FALHA2_HASH_CLARO = Boolean.getBoolean("tpf.falha2");
    public static final boolean FALHA3_ACK_ANTES_GRAVAR = Boolean.getBoolean("tpf.falha3");
    public static final boolean FALHA4_SO_VIVA = Boolean.getBoolean("tpf.falha4");
    public static final boolean FALHA5_MANIFESTO_PRIMEIRO = Boolean.getBoolean("tpf.falha5");
    public static final boolean FALHA6_NONCE_ZERO = Boolean.getBoolean("tpf.falha6");

    // Rede WebSocket e política de religação; tempos expressos em milissegundos.
    /** Porto local do servidor WebSocket do líder. */
    public static final int PORTO = Integer.getInteger("tpf.porto", 8765);
    /** Espera inicial entre tentativas de religação da réplica. */
    public static final long BACKOFF_MIN_MS = Long.getLong("tpf.backoffMin", 1000L);
    /** Limite superior da espera entre tentativas de religação. */
    public static final long BACKOFF_MAX_MS = Long.getLong("tpf.backoffMax", 30000L);
    // este backoff vêm o tempo até 30 s de eu arrancar novamente no terminal a replica

    // Tópicos públicos do protocolo; o tópico privado é construído abaixo.
    public static final String TOPICO_LIDER = "tpf-lider";
    public static final String TOPICO_CTL = "tpf-ctl";

    /**
     * Constrói o nome do tópico privado associado ao identificador da réplica.
     * Usado pelo líder para publicar STORE e pela réplica para subscrever o seu canal.
     */
    public static String topicReplica(String id) {
        return "tpf-r-" + id;
    }

    /**
     * Calcula o limiar de ACKs necessário para marcar um chunk como DURAVEL.
     * Catalog.confirmar() consulta este valor ao processar ACKs.
     */
    public static int quorumDuravel(int r) {
        int maioria = (r / 2) + 1;
        return Math.max(W_MIN, maioria);
    }

    public static final class FetchMsg {
        public final String pedido, chunkId;
        public FetchMsg(String pedido, String chunkId) { this.pedido = pedido; this.chunkId = chunkId; }
        public String encode() { return "FETCH;" + pedido + ";" + chunkId; }
        public static FetchMsg decode(String msg) {
            String[] p = msg.split(";", -1);
            if (p.length != 3 || !p[0].equals("FETCH")) throw new IllegalArgumentException("FETCH invalido");
            return new FetchMsg(p[1], p[2]);
        }
    }

    public static final class DataMsg {
        public final String replica, pedido, chunkId, saltB64, nonceB64, dadosB64;
        public final int versaoChave;
        public DataMsg(String replica, String pedido, String chunkId, int versaoChave,
                       String saltB64, String nonceB64, String dadosB64) {
            this.replica = replica; this.pedido = pedido; this.chunkId = chunkId;
            this.versaoChave = versaoChave; this.saltB64 = saltB64;
            this.nonceB64 = nonceB64; this.dadosB64 = dadosB64;
        }
        public String encode() {
            return "DATA;" + replica + ";" + pedido + ";" + chunkId + ";" + versaoChave + ";" +
                    saltB64 + ";" + nonceB64 + ";" + dadosB64;
        }
        public static DataMsg decode(String msg) {
            String[] p = msg.split(";", 8);
            if (p.length != 8 || !p[0].equals("DATA")) throw new IllegalArgumentException("DATA invalido");
            return new DataMsg(p[1], p[2], p[3], Integer.parseInt(p[4]), p[5], p[6], p[7]);
        }
    }

    public static final class DeleteMsg {
        public final String chunkId;
        public DeleteMsg(String chunkId) { this.chunkId = chunkId; }
        public String encode() { return "DELETE;" + chunkId; }
        public static DeleteMsg decode(String msg) {
            String[] p = msg.split(";", -1);
            if (p.length != 2 || !p[0].equals("DELETE")) throw new IllegalArgumentException("DELETE invalido");
            return new DeleteMsg(p[1]);
        }
    }

    public static final class ManifestoMsg {
        public final int versao, versaoChave;
        public final String chunkId, saltB64, nonceB64, dadosB64;
        public ManifestoMsg(int versao, String chunkId, int versaoChave,
                            String saltB64, String nonceB64, String dadosB64) {
            this.versao = versao; this.chunkId = chunkId; this.versaoChave = versaoChave;
            this.saltB64 = saltB64; this.nonceB64 = nonceB64; this.dadosB64 = dadosB64;
        }
        public String encode() {
            return "MANIFESTO;" + versao + ";" + chunkId + ";" + versaoChave + ";" +
                    saltB64 + ";" + nonceB64 + ";" + dadosB64;
        }
        public static ManifestoMsg decode(String msg) {
            String[] p = msg.split(";", 7);
            if (p.length != 7 || !p[0].equals("MANIFESTO")) throw new IllegalArgumentException("MANIFESTO invalido");
            return new ManifestoMsg(Integer.parseInt(p[1]), p[2], Integer.parseInt(p[3]), p[4], p[5], p[6]);
        }
    }

    public static final class ManifestoReqMsg {
        public final String pedido;
        public ManifestoReqMsg(String pedido) { this.pedido = pedido; }
        public String encode() { return "MANIFESTO?;" + pedido; }
        public static ManifestoReqMsg decode(String msg) {
            String[] p = msg.split(";", -1);
            if (p.length != 2 || !p[0].equals("MANIFESTO?")) throw new IllegalArgumentException("MANIFESTO? invalido");
            return new ManifestoReqMsg(p[1]);
        }
    }

    public static final class InventarioReqMsg {
        public final String pedido;
        public InventarioReqMsg(String pedido) { this.pedido = pedido; }
        public String encode() { return "INVENTARIO?;" + pedido; }
        public static InventarioReqMsg decode(String msg) {
            String[] p = msg.split(";", -1);
            if (p.length != 2 || !p[0].equals("INVENTARIO?")) throw new IllegalArgumentException("INVENTARIO? invalido");
            return new InventarioReqMsg(p[1]);
        }
    }

    public static final class InventarioMsg {
        public final String replica, pedido;
        public final List<String> chunkIds;
        public InventarioMsg(String replica, String pedido, List<String> chunkIds) {
            this.replica = replica; this.pedido = pedido;
            this.chunkIds = Collections.unmodifiableList(new ArrayList<>(chunkIds));
        }
        public String encode() {
            return "INVENTARIO;" + replica + ";" + pedido + ";" + chunkIds.size() + ";" + String.join(",", chunkIds);
        }
        public static InventarioMsg decode(String msg) {
            String[] p = msg.split(";", 5);
            if (p.length != 5 || !p[0].equals("INVENTARIO")) throw new IllegalArgumentException("INVENTARIO invalido");
            int n = Integer.parseInt(p[3]);
            if (n == 0) return new InventarioMsg(p[1], p[2], Collections.emptyList());
            String[] ids = p[4].split(",", -1);
            if (ids.length != n) throw new IllegalArgumentException("contador INVENTARIO invalido");
            List<String> lista = new ArrayList<>();
            for (String id : ids) if (!id.isBlank()) lista.add(id);
            if (lista.size() != n) throw new IllegalArgumentException("lista INVENTARIO invalida");
            return new InventarioMsg(p[1], p[2], lista);
        }
    }

    public static final class PosseReqMsg {
        public final String pedido, chunkId, nonceB64;
        public final long inicio, comprimento;
        public PosseReqMsg(String pedido, String chunkId, long inicio, long comprimento, String nonceB64) {
            this.pedido = pedido; this.chunkId = chunkId; this.inicio = inicio;
            this.comprimento = comprimento; this.nonceB64 = nonceB64;
        }
        public String encode() {
            return "POSSE?;" + pedido + ";" + chunkId + ";" + inicio + ";" + comprimento + ";" + nonceB64;
        }
        public static PosseReqMsg decode(String msg) {
            String[] p = msg.split(";", -1);
            if (p.length != 6 || !p[0].equals("POSSE?")) throw new IllegalArgumentException("POSSE? invalido");
            return new PosseReqMsg(p[1], p[2], Long.parseLong(p[3]), Long.parseLong(p[4]), p[5]);
        }
    }

    public static final class PosseMsg {
        public final String replica, pedido, hash;
        public PosseMsg(String replica, String pedido, String hash) {
            this.replica = replica; this.pedido = pedido; this.hash = hash;
        }
        public String encode() { return "POSSE;" + replica + ";" + pedido + ";" + hash; }
        public static PosseMsg decode(String msg) {
            String[] p = msg.split(";", -1);
            if (p.length != 4 || !p[0].equals("POSSE")) throw new IllegalArgumentException("POSSE invalido");
            return new PosseMsg(p[1], p[2], p[3]);
        }
    }

    private Wire() {}
}