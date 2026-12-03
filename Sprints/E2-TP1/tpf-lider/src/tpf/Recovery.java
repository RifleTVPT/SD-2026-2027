package tpf;

import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiConsumer;

/**
 * Motor de Recuperação Parcial e Total do Líder (Sprint E2-04).
 *
 * PAPEL NO SISTEMA:
 * Implementa os dois fluxos de recuperação de dados diretamente a partir das réplicas:
 * 1. Recuperação Parcial — recuperar(lsnDe, lsnAte):
 *    - Usada pelo comando Discord `/recuperar <de> <ate>` com o líder em funcionamento normal.
 *    - Consulta o Catalog para encontrar os chunks do intervalo, ordena as réplicas não mortas pelo
 *      heartbeat mais recente (menor latência), pede cada chunk com FETCH, valida SHA-256 == chunkId
 *      ANTES de decifrar com ChunkCrypto.open() e contorna cópias corrompidas registando INTEGRIDADE.
 *    - Nunca lê 'selados/' nem 'registos.log'.
 * 2. Recuperação Total — recuperarTudo(reconciler):
 *    - Executada automaticamente no arranque do LeaderBot quando 'master.key' existe mas 'catalogo.txt' não.
 *    - Difunde MANIFESTO? em 'tpf-ctl' durante ESPERA_MANIFESTO_MS, autentica cada manifesto com a MK
 *      e aceita apenas a versão mais alta (ignorando manifestos antigos ou adulterados).
 *    - Difunde INVENTARIO? em 'tpf-ctl' para incorporar alterações posteriores ao manifesto, vai buscar
 *      todos os chunks via FETCH e reescreve atomicamente 'registos.log' e 'catalogo.txt' (RECUPERADO).
 *
 * MODELO DE THREADS E CONCORRÊNCIA:
 * - recuperar() corre numa thread dedicada do comando `/recuperar` (para não bloquear o gateway JDA).
 * - recuperarTudo() corre no arranque antes de iniciar o Reconciler; a flag 'emRecuperacaoTotal'
 *   impede que INVENTARIOs espontâneos disparem DELETEs antes da reconstrução do catálogo.
 * - fetchesPendentes, manifestosPorReplica e inventariosPorReplica usam ConcurrentHashMap para
 *   receber respostas assíncronas das threads WebSocket do PubSubHub.
 *
 * ONDE É UTILIZADA:
 * Instanciada em LeaderBot() e chamada no arranque (recuperação total) e em `/recuperar` (parcial).
 */
public final class Recovery {
    private final Path baseDir;
    private final Catalog catalog;
    private final ReplicaRegistry registry;
    private final PubSubHub hub;
    private final ChunkCrypto crypto;
    private final BiConsumer<String, String> logger;
    private final AtomicLong pedidos = new AtomicLong();
    private static final ConcurrentMap<String, CompletableFuture<Wire.DataMsg>> fetchesPendentes =
            new ConcurrentHashMap<>();
    private static final ConcurrentMap<String, CompletableFuture<Wire.ManifestoMsg>> manifestosPendentes =
            new ConcurrentHashMap<>();
    private static volatile String pedidoManifesto;
    private static volatile String pedidoInventario;
    private final ConcurrentMap<String, Wire.ManifestoMsg> manifestos =
            new ConcurrentHashMap<>();
    private final ConcurrentMap<String, List<String>> inventarios =
            new ConcurrentHashMap<>();
    private final ConcurrentMap<String, Wire.ManifestoMsg> manifestosPorReplica =
            new ConcurrentHashMap<>();
    private final ConcurrentMap<String, Wire.InventarioMsg> inventariosPorReplica =
            new ConcurrentHashMap<>();
    private volatile boolean emRecolhaManifestos;
    private volatile boolean emRecuperacaoTotal;
    private volatile String pedidoInventarioTotal;
    private final List<String> replicasUsadasUltima = Collections.synchronizedList(new ArrayList<>());
    private final List<String> falhasIntegridadeUltima = Collections.synchronizedList(new ArrayList<>());

    public Recovery(Path baseDir, Catalog catalog, ReplicaRegistry registry,
                    PubSubHub hub, ChunkCrypto crypto, BiConsumer<String, String> logger) {
        this.baseDir = baseDir; this.catalog = catalog; this.registry = registry;
        this.hub = hub; this.crypto = crypto; this.logger = logger;
    }

    /**
     * Completa o pedido FETCH pendente quando chega uma mensagem DATA válida da réplica esperada.
     * Onde é utilizado: onDataResposta() a partir de LeaderBot.processarMensagemLider().
     */
    public static boolean processarRespostaData(String replicaAutenticada, Wire.DataMsg msg) {
        if (!replicaAutenticada.equals(msg.replica)) return false;
        CompletableFuture<Wire.DataMsg> futuro =
                fetchesPendentes.remove(msg.pedido + "|" + replicaAutenticada);
        if (futuro == null) return false;
        futuro.complete(msg);
        return true;
    }

    public boolean onDataResposta(String replicaAutenticada, Wire.DataMsg msg) {
        return processarRespostaData(replicaAutenticada, msg);
    }

    /** Recebe um MANIFESTO enviado em resposta a MANIFESTO? durante a recuperação total. */
    public void onManifestoResposta(String replicaAutenticada, Wire.ManifestoMsg msg) {
        if (emRecolhaManifestos) {
            manifestosPorReplica.putIfAbsent(replicaAutenticada, msg);
        }
    }

    /** Recebe um INVENTARIO enviado em resposta a INVENTARIO? durante a recuperação total. */
    public void onInventarioResposta(String replicaAutenticada, Wire.InventarioMsg msg) {
        if (!replicaAutenticada.equals(msg.replica)) return;
        if (pedidoInventarioTotal != null && pedidoInventarioTotal.equals(msg.pedido)) {
            inventariosPorReplica.putIfAbsent(replicaAutenticada, msg);
        }
    }

    public static boolean processarRespostaManifesto(String replicaAutenticada, Wire.ManifestoMsg msg) {
        return replicaAutenticada != null && msg != null;
    }

    public static boolean processarPosse(Wire.PosseMsg msg, String replicaAutenticada) {
        return msg != null && msg.replica.equals(replicaAutenticada);
    }

    /**
     * Recuperação parcial: lê os registos no intervalo [lsnDe, lsnAte] apenas a partir das réplicas,
     * ordenados por LSN, sem consultar 'selados/' nem 'registos.log'.
     * Onde é utilizado: LeaderBot ao executar o slash command `/recuperar`.
     */
    public synchronized List<Chunk.RecordEntry> recuperar(long lsnDe, long lsnAte) {
        replicasUsadasUltima.clear();
        falhasIntegridadeUltima.clear();
        List<Chunk.RecordEntry> resultado = new ArrayList<>();
        for (Catalog.EntradaCatalogo entrada : catalog.chunksEntre(lsnDe, lsnAte)) {
            byte[] dados = pedirChunk(entrada.chunkId);
            if (dados == null) {
                logger.accept("ERRO", "LSN sem copia valida " + entrada.lsnDe + "-" + entrada.lsnAte);
                continue;
            }
            try {
                resultado.addAll(Chunk.deserialize(dados));
            } catch (Exception e) {
                logger.accept("ERRO", "desserializacao " + entrada.chunkId);
            }
        }
        resultado.sort(Comparator.comparingLong(r -> r.lsn));
        List<Chunk.RecordEntry> intervalo = new ArrayList<>();
        for (Chunk.RecordEntry r : resultado) {
            if (r.lsn >= lsnDe && r.lsn <= lsnAte) intervalo.add(r);
        }
        return intervalo;
    }

    /**
     * Pede um chunk às réplicas não mortas que o possuem (ordenadas pelo último heartbeat recebido).
     * Verifica SHA-256 antes de decifrar com ChunkCrypto.open(); em falha regista INTEGRIDADE e tenta a seguinte.
     */
    private byte[] pedirChunk(String chunkId) {
        List<ReplicaRegistry.InfoReplica> candidatas = new ArrayList<>();
        for (String replica : catalog.copias(chunkId)) {
            for (ReplicaRegistry.InfoReplica r : registry.snapshot()) {
                if (r.id.equals(replica) && r.monitor.getEstado() != HeartbeatMonitor.Estado.MORTA) {
                    candidatas.add(r);
                }
            }
        }
        candidatas.sort(Comparator.comparingLong(
                (ReplicaRegistry.InfoReplica r) -> r.monitor.getUltimoHbMs()).reversed());
        for (ReplicaRegistry.InfoReplica replica : candidatas) {
            String pedido = "fetch-" + pedidos.incrementAndGet();
            String chave = pedido + "|" + replica.id;
            CompletableFuture<Wire.DataMsg> futuro = new CompletableFuture<>();
            fetchesPendentes.put(chave, futuro);
            try {
                hub.publish(Wire.topicReplica(replica.id),
                        new Wire.FetchMsg(pedido, chunkId).encode());
                Wire.DataMsg data = futuro.get(Wire.ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
                byte[] cifrado = Base64.getDecoder().decode(data.dadosB64);
                String hash;
                try {
                    hash = ChunkCrypto.sha256Hex(cifrado);
                } catch (Exception e) {
                    logger.accept("INTEGRIDADE", chunkId + ";" + replica.id);
                    falhasIntegridadeUltima.add(chunkId + ";" + replica.id);
                    continue;
                }
                if (!hash.equalsIgnoreCase(chunkId)) {
                    logger.accept("INTEGRIDADE", chunkId + ";" + replica.id);
                    falhasIntegridadeUltima.add(chunkId + ";" + replica.id);
                    continue;
                }
                byte[] salt = Base64.getDecoder().decode(data.saltB64);
                byte[] nonce = Base64.getDecoder().decode(data.nonceB64);
                ChunkCrypto.Sealed sealed =
                        new ChunkCrypto.Sealed(chunkId, data.versaoChave, salt, nonce, cifrado);
                try {
                    byte[] plano = crypto.open(sealed);
                    replicasUsadasUltima.add(replica.id);
                    return plano;
                } catch (Exception e) {
                    logger.accept("INTEGRIDADE", chunkId + ";" + replica.id);
                    falhasIntegridadeUltima.add(chunkId + ";" + replica.id);
                }
            } catch (TimeoutException ignored) {
            } catch (Exception e) {
                logger.accept("ERRO", "fetch " + chunkId + " " + replica.id);
            } finally {
                fetchesPendentes.remove(chave);
            }
        }
        return null;
    }

    public byte[] pedirChunkRaw(String chunkId) {
        return pedirChunk(chunkId);
    }

    public static ConcurrentMap<String, CompletableFuture<Wire.DataMsg>> fetchesPendentes() {
        return fetchesPendentes;
    }

    /** Devolve o resumo das réplicas usadas e falhas de integridade da última recuperação parcial. */
    public String getResumoRecuperacao() {
        return "Replica(s): " + String.join(",", replicasUsadasUltima) +
                "\nFalhas de integridade: " +
                (falhasIntegridadeUltima.isEmpty() ? "nenhuma" : String.join(",", falhasIntegridadeUltima));
    }

    /** Indica se o líder está atualmente em recuperação total (impede DELETE prematuro no Reconciler). */
    public boolean isEmRecuperacaoTotal() {
        return emRecuperacaoTotal;
    }

    /**
     * Recuperação total após perda do disco do líder (arranque só com master.key e replicas.txt).
     * Reconstrói catalogo.txt e registos.log a partir do manifesto de maior versão e dos inventários.
     * Onde é utilizado: Construtor de LeaderBot.
     */
    public synchronized boolean recuperarTudo(Reconciler reconciler) {
        if (Files.exists(baseDir.resolve("catalogo.txt"))) return false;
        emRecuperacaoTotal = true;
        try {
            return executarRecuperarTudo(reconciler);
        } finally {
            emRecuperacaoTotal = false;
        }
    }

    private boolean executarRecuperarTudo(Reconciler reconciler) {
        pedidoManifesto = "manifesto-" + pedidos.incrementAndGet();
        manifestos.clear();
        manifestosPorReplica.clear();
        emRecolhaManifestos = true;
        try {
            String req = new Wire.ManifestoReqMsg(pedidoManifesto).encode();
            long inicio = System.currentTimeMillis();
            long fim = inicio + Wire.ESPERA_MANIFESTO_MS;
            long ultimoEnvio = 0;
            while (System.currentTimeMillis() < fim) {
                long agora = System.currentTimeMillis();
                if (agora - ultimoEnvio >= 1500) {
                    hub.publish(Wire.TOPICO_CTL, req);
                    ultimoEnvio = agora;
                }
                if (Wire.FALHA5_MANIFESTO_PRIMEIRO && !manifestosPorReplica.isEmpty()) break;
                Thread.sleep(200);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            emRecolhaManifestos = false;
        }
        Wire.ManifestoMsg escolhido = null;
        for (Wire.ManifestoMsg m : manifestosPorReplica.values()) {
            if (escolhido != null && Wire.FALHA5_MANIFESTO_PRIMEIRO) break;
            try {
                ChunkCrypto.Sealed s = new ChunkCrypto.Sealed(m.chunkId, m.versaoChave,
                        Base64.getDecoder().decode(m.saltB64),
                        Base64.getDecoder().decode(m.nonceB64),
                        Base64.getDecoder().decode(m.dadosB64));
                byte[] plano = crypto.open(s);
                if (Wire.FALHA5_MANIFESTO_PRIMEIRO || escolhido == null || m.versao > escolhido.versao) {
                    catalog.deManifesto(plano);
                    escolhido = m;
                }
            } catch (Exception e) {
                logger.accept("INTEGRIDADE", "manifesto;" + m.chunkId);
            }
        }
        if (escolhido == null) return false;

        inventariosPorReplica.clear();
        pedidoInventarioTotal = "inv-total-" + pedidos.incrementAndGet();
        hub.publish(Wire.TOPICO_CTL,
                new Wire.InventarioReqMsg(pedidoInventarioTotal).encode());
        long fimInventarios = System.currentTimeMillis() + Wire.ACK_TIMEOUT_MS;
        while (System.currentTimeMillis() < fimInventarios) {
            if (inventariosPorReplica.size() >= registry.snapshot().size()) break;
            try { Thread.sleep(150); } catch (InterruptedException e) { Thread.currentThread().interrupt(); break; }
        }
        pedidoInventarioTotal = null;
        for (Map.Entry<String, Wire.InventarioMsg> entry : inventariosPorReplica.entrySet()) {
            reconciler.onInventario(entry.getKey(), entry.getValue().chunkIds);
        }

        try {
            List<Chunk.RecordEntry> todos = new ArrayList<>();
            for (Catalog.EntradaCatalogo entrada : catalog.todas()) {
                byte[] dados = pedirChunk(entrada.chunkId);
                if (dados != null) todos.addAll(Chunk.deserialize(dados));
            }
            todos.sort(Comparator.comparingLong(r -> r.lsn));
            StringBuilder log = new StringBuilder();
            long de = todos.isEmpty() ? 0 : todos.get(0).lsn;
            long ate = todos.isEmpty() ? 0 : todos.get(todos.size() - 1).lsn;
            for (Chunk.RecordEntry r : todos) log.append(r.toLine()).append('\n');
            AtomicRewriter.rewrite(baseDir.resolve("registos.log"), log.toString().getBytes(StandardCharsets.UTF_8));
            catalog.gravarAtomico();

            int novaVersao = escolhido.versao + 1;
            reconciler.setVersaoManifesto(novaVersao);
            Files.writeString(baseDir.resolve("manifesto.version"),
                    Integer.toString(novaVersao),
                    StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
            logger.accept("RECUPERADO", de + ";" + ate + ";" + todos.size());
            return true;
        } catch (Exception e) {
            logger.accept("ERRO", "recuperarTudo " + e.getMessage());
            return false;
        }
    }

    public void recolherManifesto(Wire.ManifestoMsg msg) {
        if (pedidoManifesto != null) manifestos.put(msg.chunkId + "|" + msg.versao, msg);
    }

    public void recolherInventario(String replica, Wire.InventarioMsg msg) {
        inventarios.put(replica, msg.chunkIds);
        if (pedidoInventario != null && msg.pedido.equals(pedidoInventario)) {
            Set<String> conhecidos = new HashSet<>();
            for (Catalog.EntradaCatalogo e : catalog.todas()) conhecidos.add(e.chunkId);
            for (String chunkId : msg.chunkIds) {
                if (!conhecidos.contains(chunkId)) {
                    hub.publish(Wire.topicReplica(replica), new Wire.DeleteMsg(chunkId).encode());
                } else {
                    catalog.adicionarReplica(chunkId, replica);
                }
            }
        }
    }

    public final class AtomicRewriter {
        private AtomicRewriter() {}
        static void rewrite(Path destino, byte[] dados) throws Exception {
            Path tmp = destino.resolveSibling(destino.getFileName() + ".tmp");
            Files.write(tmp, dados, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
            Files.move(tmp, destino, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        }
    }
}
