package tpf;

import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiConsumer;

/**
 * Reconciliador Periódico e Motor de Anti-Entropia do Líder (Sprint E2-04).
 *
 * PAPEL NO SISTEMA:
 * Mantém dinamicamente o fator de replicação R_ATUAL ao longo do tempo e verifica a posse real dos dados:
 * 1. repararSubreplicados(): Conta as cópias em réplicas não MORTA (VIVA e SUSPEITA). Se houver < R_ATUAL,
 *    ordena numa fila de prioridade (menos cópias primeiro) e repara até REPARACOES_POR_RONDA chunks por ronda,
 *    lendo de 'selados/' ou pedindo por FETCH a uma réplica viva (validando o SHA-256 antes de reenviar).
 * 2. removerExcesso(): Se houver > R_ATUAL cópias não mortas (ex.: após regresso de réplica ou descida de R),
 *    envia DELETE às réplicas com menos espaço livre efetivo até restarem R_ATUAL cópias.
 * 3. desafiarPosse(): Envia 1 desafio POSSE? por ronda a uma réplica VIVA e chunk aleatórios, usando um dos
 *    8 desafios pré-calculados em 'desafios.txt'. Se falhar ou expirar, remove a cópia do catálogo (POSSE_FALHOU).
 * 4. publicarManifesto(): A cada MANIFESTO_MS (15 s) ou quando o catálogo muda, serializa, cifra com ChunkCrypto
 *    e envia o manifesto versionado às réplicas não mortas.
 * 5. onInventario(): Recebe inventários espontâneos/pedidos, repõe cópias conhecidas e apaga chunks desconhecidos.
 *
 * MODELO DE THREADS E CONCORRÊNCIA:
 * - Corre periodicamente a cada RECONCILIACAO_MS (5 s) numa thread dedicada (ScheduledExecutorService "tpf-reconciler").
 * - As callbacks de rede (processarPosse, onInventario, conclusaoReparacao) são chamadas pelas threads do PubSubHub.
 * - O estado dos desafios e a versão do manifesto são protegidos por 'synchronized(this)'; o catálogo e o
 *   registo de réplicas usam os seus próprios monitores sincronizados, sem locks encadeados circulares.
 *
 * ONDE É UTILIZADA:
 * Instanciada e iniciada em LeaderBot (após eventual recuperação total).
 */
public final class Reconciler {
    private final Path baseDir;
    private final Catalog catalog;
    private final ReplicaRegistry registry;
    private final PubSubHub hub;
    private final ChunkCrypto crypto;
    private final BiConsumer<String, String> logger;
    private final ScheduledExecutorService executor =
            Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "tpf-reconciler");
                t.setDaemon(true);
                return t;
            });
    private final SecureRandom random = new SecureRandom();
    private final Map<String, CompletableFuture<Wire.PosseMsg>> possesPendentes = new ConcurrentHashMap<>();
    private final Map<String, List<DesafioPersistido>> desafiosPorChunk = new LinkedHashMap<>();
    private final AtomicLong seqPedido = new AtomicLong();
    private final Path desafiosPath;
    private final Map<String, CompletableFuture<Wire.DataMsg>> fetchesReparacao = new ConcurrentHashMap<>();
    private volatile int reparacoesEmCurso;
    private int versaoManifesto;
    private boolean catalogoMudou;
    private long ultimaPublicacaoManifesto;

    public static final class DesafioPersistido {
        public final String chunkId, nonceB64, esperado;
        public final long inicio, comprimento;
        public boolean usado;

        public DesafioPersistido(String chunkId, long inicio, long comprimento,
                                 String nonceB64, String esperado) {
            this.chunkId = chunkId;
            this.inicio = inicio;
            this.comprimento = comprimento;
            this.nonceB64 = nonceB64;
            this.esperado = esperado;
        }
    }

    /**
     * Inicializa o reconciliador, carregando a versão do manifesto e os desafios pendentes de 'desafios.txt'.
     * O agendamento periódico só arranca quando iniciar() é chamado (após eventual recuperarTudo()).
     */
    public Reconciler(Path baseDir, Catalog catalog, ReplicaRegistry registry,
                      PubSubHub hub, ChunkCrypto crypto, BiConsumer<String, String> logger) {
        this.baseDir = baseDir;
        this.catalog = catalog;
        this.registry = registry;
        this.hub = hub;
        this.crypto = crypto;
        this.logger = logger;
        this.desafiosPath = baseDir.resolve("desafios.txt");
        this.versaoManifesto = carregarVersaoManifesto();
        carregarDesafios();
    }

    /**
     * Arranca o ciclo periódico de reconciliação (ronda() a cada RECONCILIACAO_MS).
     * Onde é utilizado: LeaderBot() depois de concluir a recuperação total (se necessária).
     */
    public void iniciar() {
        this.ultimaPublicacaoManifesto = System.currentTimeMillis();
        executor.scheduleAtFixedRate(this::ronda, Wire.RECONCILIACAO_MS,
                Wire.RECONCILIACAO_MS, TimeUnit.MILLISECONDS);
    }

    /**
     * Atualiza a versão em memória do manifesto (usado após recuperação total para evitar versões repetidas).
     * Onde é utilizado: Recovery.executarRecuperarTudo().
     */
    public synchronized void setVersaoManifesto(int v) {
        if (v > this.versaoManifesto) {
            this.versaoManifesto = v;
        }
    }

    private int carregarVersaoManifesto() {
        try {
            Path p = baseDir.resolve("manifesto.version");
            if (Files.exists(p)) return Integer.parseInt(Files.readString(p, StandardCharsets.UTF_8).trim());
        } catch (Exception ignored) {}
        return 0;
    }

    /**
     * Sinaliza que o catálogo ou R mudou para publicar um novo manifesto logo na próxima ronda.
     * Onde é utilizado: LeaderBot (/config r, ACK) e Reconciler (reparação, remoção, posse, inventário).
     */
    public synchronized void marcarCatalogoMudou() { catalogoMudou = true; }

    /** Devolve o número de reparações atualmente em curso (para /estado). */
    public synchronized int getReparacoesEmCurso() { return reparacoesEmCurso; }

    /** Decrementa o contador de reparações em curso após ACK ou timeout (LeaderBot). */
    public synchronized void conclusaoReparacao(boolean valida) {
        reparacoesEmCurso = Math.max(0, reparacoesEmCurso - 1);
    }

    /**
     * Pré-calcula DESAFIOS_POR_CHUNK (8) desafios de posse aleatórios de 1 KB sobre o ficheiro .bin selado
     * e persiste-os atomicamente em 'desafios.txt'.
     * Onde é utilizado: LeaderBot.sealOpenChunk().
     */
    public synchronized void gerarDesafiosChunk(ChunkCrypto.Sealed sealed) {
        try {
            Path bin = baseDir.resolve("selados").resolve(sealed.id + ".bin");
            byte[] dados = Files.readAllBytes(bin);
            List<DesafioPersistido> novos = new ArrayList<>();

            for (int i = 0; i < Wire.DESAFIOS_POR_CHUNK; i++) {
                long inicio = dados.length <= Wire.DESAFIO_BYTES
                        ? 0 : random.nextLong(dados.length - Wire.DESAFIO_BYTES + 1);
                int comprimento = (int) Math.min(Wire.DESAFIO_BYTES, dados.length - inicio);
                byte[] nonce = new byte[16];
                if (Wire.FALHA6_NONCE_ZERO) Arrays.fill(nonce, (byte) 0);
                else random.nextBytes(nonce);

                byte[] parte = Arrays.copyOfRange(dados, (int) inicio, (int) inicio + comprimento);
                MessageDigest md = MessageDigest.getInstance("SHA-256");
                md.update(nonce);
                md.update(parte);

                String nonceB64 = Base64.getEncoder().encodeToString(nonce);
                // Formata diretamente os 32 bytes de md.digest() sem aplicar SHA-256 uma segunda vez
                String esperado = HexFormat.of().formatHex(md.digest());

                novos.add(new DesafioPersistido(sealed.id, inicio, comprimento, nonceB64, esperado));
            }

            desafiosPorChunk.put(sealed.id, novos);
            persistirDesafios();
        } catch (Exception e) {
            logger.accept("ERRO", "desafios " + sealed.id + " " + e.getMessage());
        }
    }

    /**
     * Executa uma ronda completa de anti-entropia pela ordem da especificação:
     * 1) repararSubreplicados -> 2) removerExcesso -> 3) desafiarPosse -> 4) publicarManifesto.
     */
    public void ronda() {
        try {
            repararSubreplicados();
            removerExcesso();
            desafiarPosse();
            publicarManifesto();
        } catch (Exception e) {
            logger.accept("ERRO", "reconciliador " + e.getMessage());
        }
    }

    /**
     * Repara chunks com menos de R_ATUAL cópias em réplicas não MORTA (VIVA + SUSPEITA),
     * dando prioridade aos que têm menos cópias (até REPARACOES_POR_RONDA por ronda).
     */
    private void repararSubreplicados() {
        PriorityQueue<Catalog.EntradaCatalogo> fila = new PriorityQueue<>(
                Comparator.comparingInt((Catalog.EntradaCatalogo e) -> catalog.copiasNaoMortas(e.chunkId, registry).size())
                        .thenComparing(e -> e.chunkId));
        for (Catalog.EntradaCatalogo e : catalog.todas()) {
            int copias = catalog.copiasNaoMortas(e.chunkId, registry).size();
            if (copias < Wire.R_ATUAL) {
                logger.accept("SUBREPLICADO", e.chunkId + " " + copias + "/" + Wire.R_ATUAL);
                fila.add(e);
            }
        }

        int reparados = 0;
        while (!fila.isEmpty() && reparados++ < Wire.REPARACOES_POR_RONDA) {
            Catalog.EntradaCatalogo e = fila.remove();
            Set<String> atuais = catalog.copiasNaoMortas(e.chunkId, registry);
            Set<String> excluidas = new LinkedHashSet<>(e.replicas);
            List<String> destinos = registry.reserveAndChoose(e.chunkId, e.tamanho,
                    Wire.R_ATUAL - atuais.size(), excluidas);
            if (destinos.isEmpty()) continue;

            ChunkDados dados = lerOuPedirChunk(e);
            if (dados == null) {
                for (String destino : destinos) {
                    registry.libertar(destino, e.tamanho);
                }
                continue;
            }

            try {
                String hdrB64 = Base64.getEncoder().encodeToString(dados.hdrTexto.getBytes(StandardCharsets.UTF_8));
                String binB64 = Base64.getEncoder().encodeToString(dados.bin);
                for (String destino : destinos) {
                    reparacoesEmCurso++;
                    LeaderBot.enviarStoreReparacao(e.chunkId, e.tamanho, destino, hdrB64, binB64);
                    logger.accept("REPARACAO", e.chunkId + ";" + dados.origem + ";" + destino);
                    marcarCatalogoMudou();
                }
            } catch (Exception ex) {
                for (String destino : destinos) {
                    registry.libertar(destino, e.tamanho);
                }
                logger.accept("ERRO", "reparacao " + e.chunkId + " " + ex.getMessage());
            }
        }
    }

    private static final class ChunkDados {
        final byte[] bin;
        final String hdrTexto;
        final String origem;
        ChunkDados(byte[] bin, String hdrTexto, String origem) {
            this.bin = bin; this.hdrTexto = hdrTexto; this.origem = origem;
        }
    }

    /**
     * Obtém os bytes cifrados (.bin) e metadados (.hdr) de 'selados/' ou, se já não existirem
     * localmente, pede por FETCH a uma réplica não morta e valida SHA-256(dados) == chunkId.
     */
    private ChunkDados lerOuPedirChunk(Catalog.EntradaCatalogo e) {
        try {
            Path bin = baseDir.resolve("selados").resolve(e.chunkId + ".bin");
            Path hdr = baseDir.resolve("selados").resolve(e.chunkId + ".hdr");
            if (Files.exists(bin) && Files.exists(hdr)) {
                byte[] dados = Files.readAllBytes(bin);
                if (ChunkCrypto.sha256Hex(dados).equals(e.chunkId)) {
                    String hdrTexto = Files.readString(hdr, StandardCharsets.UTF_8).trim();
                    return new ChunkDados(dados, hdrTexto, "selados");
                }
            }
            for (String replica : catalog.copiasNaoMortas(e.chunkId, registry)) {
                Wire.DataMsg resp = pedirDataReparacao(replica, e.chunkId);
                if (resp != null) {
                    byte[] dados = Base64.getDecoder().decode(resp.dadosB64);
                    if (ChunkCrypto.sha256Hex(dados).equals(e.chunkId)) {
                        String hdrTexto = resp.versaoChave + ";" + resp.saltB64 + ";" + resp.nonceB64;
                        return new ChunkDados(dados, hdrTexto, replica);
                    }
                }
            }
        } catch (Exception ex) {
            logger.accept("ERRO", "obter bytes " + e.chunkId + " " + ex.getMessage());
        }
        return null;
    }

    private Wire.DataMsg pedirDataReparacao(String replica, String chunkId) {
        String pedido = "fetch-" + System.nanoTime();
        CompletableFuture<Wire.DataMsg> future = new CompletableFuture<>();
        String chave = pedido + "|" + replica;
        try {
            fetchesReparacao.put(chave, future);
            Recovery.fetchesPendentes().put(chave, future);
            hub.publish(Wire.topicReplica(replica),
                    new Wire.FetchMsg(pedido, chunkId).encode());
            return future.get(Wire.ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
        } catch (Exception ignored) {
            return null;
        } finally {
            fetchesReparacao.remove(chave);
            Recovery.fetchesPendentes().remove(chave);
        }
    }

    /**
     * Remove cópias em excesso quando existem mais de R_ATUAL cópias em réplicas não mortas,
     * enviando DELETE primeiro às réplicas com menor espaço livre efetivo.
     */
    private void removerExcesso() {
        for (Catalog.EntradaCatalogo e : catalog.todas()) {
            Set<String> copias = catalog.copiasNaoMortas(e.chunkId, registry);
            if (copias.size() <= Wire.R_ATUAL) continue;
            logger.accept("EXCESSO", e.chunkId + " " + copias.size() + "/" + Wire.R_ATUAL);
            List<ReplicaRegistry.InfoReplica> ordenadas = new ArrayList<>();
            for (String id : copias) {
                for (ReplicaRegistry.InfoReplica r : registry.snapshot()) {
                    if (r.id.equals(id)) ordenadas.add(r);
                }
            }
            ordenadas.sort(Comparator.comparingLong(r -> r.livreEfetivo()));
            int excesso = copias.size() - Wire.R_ATUAL;
            for (int i = 0; i < Math.min(excesso, ordenadas.size()); i++) {
                String replica = ordenadas.get(i).id;
                hub.publish(Wire.topicReplica(replica), new Wire.DeleteMsg(e.chunkId).encode());
                catalog.removerReplica(e.chunkId, replica);
                logger.accept("REMOVIDO", e.chunkId + " " + replica);
                marcarCatalogoMudou();
            }
        }
    }

    /**
     * Escolhe aleatoriamente um desafio ainda não usado e uma réplica VIVA detentora do chunk,
     * envia POSSE? e aguarda POSSE até ACK_TIMEOUT_MS; se falhar, remove a cópia do catálogo.
     */
    private void desafiarPosse() {
        DesafioPersistido desafio = null;
        String replica = null;
        synchronized (this) {
            List<DesafioPersistido> disponiveis = new ArrayList<>();
            for (List<DesafioPersistido> lista : desafiosPorChunk.values()) {
                for (DesafioPersistido d : lista) {
                    if (!d.usado && catalog.get(d.chunkId) != null) disponiveis.add(d);
                }
            }
            if (disponiveis.isEmpty()) return;
            Collections.shuffle(disponiveis, random);
            for (DesafioPersistido candidato : disponiveis) {
                List<String> vivas = new ArrayList<>();
                for (String r : catalog.copias(candidato.chunkId)) {
                    if (registry.estado(r) == HeartbeatMonitor.Estado.VIVA) vivas.add(r);
                }
                if (!vivas.isEmpty()) {
                    desafio = candidato;
                    replica = vivas.get(random.nextInt(vivas.size()));
                    break;
                }
            }
            if (desafio == null || replica == null) return;
            desafio.usado = true;
            persistirDesafios();
        }

        String pedido = "posse-" + seqPedido.incrementAndGet();
        String chave = pedido + "|" + replica;
        CompletableFuture<Wire.PosseMsg> futuro = new CompletableFuture<>();
        possesPendentes.put(chave, futuro);
        Wire.PosseReqMsg req = new Wire.PosseReqMsg(
                pedido, desafio.chunkId, desafio.inicio, desafio.comprimento, desafio.nonceB64);
        hub.publish(Wire.topicReplica(replica), req.encode());
        try {
            Wire.PosseMsg resposta = futuro.get(Wire.ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
            if (resposta == null || !desafio.esperado.equalsIgnoreCase(resposta.hash)) {
                posseFalhou(pedido, replica, desafio.chunkId);
            }
        } catch (Exception e) {
            posseFalhou(pedido, replica, desafio.chunkId);
        } finally {
            possesPendentes.remove(chave);
        }
    }

    /**
     * Entrega uma resposta POSSE recebida no PubSubHub ao CompletableFuture pendente da ronda.
     * Onde é utilizado: LeaderBot.processarMensagemLider().
     */
    public void processarPosse(Wire.PosseMsg msg, String replicaAutenticada) {
        if (!msg.replica.equals(replicaAutenticada)) return;
        CompletableFuture<Wire.PosseMsg> futuro =
                possesPendentes.remove(msg.pedido + "|" + replicaAutenticada);
        if (futuro == null) return;
        futuro.complete(msg);
    }

    private void posseFalhou(String pedido, String replica, String chunkId) {
        possesPendentes.remove(pedido + "|" + replica);
        logger.accept("POSSE_FALHOU", chunkId + ";" + replica);
        catalog.removerReplica(chunkId, replica);
        marcarCatalogoMudou();
    }

    private synchronized void carregarDesafios() {
        desafiosPorChunk.clear();
        if (!Files.exists(desafiosPath)) return;
        try {
            for (String line : Files.readAllLines(desafiosPath, StandardCharsets.UTF_8)) {
                if (line.isBlank()) continue;
                String[] p = line.split(";", 5);
                if (p.length != 5) continue;
                DesafioPersistido d = new DesafioPersistido(
                        p[0].trim(), Long.parseLong(p[1].trim()), Long.parseLong(p[2].trim()),
                        p[3].trim(), p[4].trim());
                desafiosPorChunk.computeIfAbsent(d.chunkId, k -> new ArrayList<>()).add(d);
            }
        } catch (Exception e) {
            logger.accept("ERRO", "carregar desafios " + e.getMessage());
        }
    }

    private synchronized void persistirDesafios() {
        try {
            StringBuilder sb = new StringBuilder();
            for (List<DesafioPersistido> lista : desafiosPorChunk.values()) {
                for (DesafioPersistido d : lista) {
                    if (!d.usado) {
                        sb.append(d.chunkId).append(';').append(d.inicio).append(';')
                                .append(d.comprimento).append(';').append(d.nonceB64).append(';')
                                .append(d.esperado).append('\n');
                    }
                }
            }
            Path tmp = baseDir.resolve("desafios.txt.tmp");
            Files.writeString(tmp, sb.toString(), StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
            Files.move(tmp, desafiosPath, StandardCopyOption.REPLACE_EXISTING,
                    StandardCopyOption.ATOMIC_MOVE);
        } catch (Exception e) {
            logger.accept("ERRO", "persistir desafios " + e.getMessage());
        }
    }

    /**
     * Serializa o catálogo, cifra com ChunkCrypto, incrementa a versão e envia MANIFESTO
     * a todas as réplicas não mortas a cada MANIFESTO_MS ou sempre que o catálogo mudou.
     */
    private void publicarManifesto() {
        long agora = System.currentTimeMillis();
        boolean periodic = agora - ultimaPublicacaoManifesto >= Wire.MANIFESTO_MS;
        if (!periodic && !catalogoMudou) return;
        try {
            byte[] plano = catalog.paraManifesto();
            ChunkCrypto.Sealed sealed = crypto.seal(plano);
            versaoManifesto++;
            Files.writeString(baseDir.resolve("manifesto.version"),
                    Integer.toString(versaoManifesto), StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
            String salt = Base64.getEncoder().encodeToString(sealed.salt);
            String nonce = Base64.getEncoder().encodeToString(sealed.nonce);
            String dados = Base64.getEncoder().encodeToString(sealed.ciphertext);
            Wire.ManifestoMsg msg = new Wire.ManifestoMsg(
                    versaoManifesto, sealed.id, sealed.keyVersion, salt, nonce, dados);
            for (ReplicaRegistry.InfoReplica r : registry.snapshot()) {
                if (r.monitor.getEstado() != HeartbeatMonitor.Estado.MORTA) {
                    hub.publish(Wire.topicReplica(r.id), msg.encode());
                }
            }
            logger.accept("MANIFESTO", Integer.toString(versaoManifesto));
            ultimaPublicacaoManifesto = agora;
            catalogoMudou = false;
        } catch (Exception e) {
            logger.accept("ERRO", "manifesto " + e.getMessage());
        }
    }

    /**
     * Reconcilia o inventário reportado por uma réplica: regista REGRESSO se estava MORTA,
     * adiciona cópias de chunks conhecidos e envia DELETE para chunks desconhecidos no catálogo.
     * Onde é utilizado: LeaderBot.processarMensagemLider() e Recovery.executarRecuperarTudo().
     */
    public void onInventario(String replica, List<String> chunkIds) {
        boolean estavaMorta = registry.estado(replica) == HeartbeatMonitor.Estado.MORTA;
        if (estavaMorta) logger.accept("REGRESSO", replica);
        Set<String> conhecidos = new HashSet<>();
        for (Catalog.EntradaCatalogo e : catalog.todas()) conhecidos.add(e.chunkId);
        for (String chunkId : chunkIds) {
            if (!conhecidos.contains(chunkId)) {
                hub.publish(Wire.topicReplica(replica), new Wire.DeleteMsg(chunkId).encode());
                continue;
            }
            catalog.adicionarReplica(chunkId, replica);
        }
        marcarCatalogoMudou();
    }

    public int getVersaoManifesto() { return versaoManifesto; }
}