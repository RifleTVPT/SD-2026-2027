package tpf;

import net.dv8tion.jda.api.JDABuilder;
import net.dv8tion.jda.api.entities.Guild;
import net.dv8tion.jda.api.entities.Member;
import net.dv8tion.jda.api.entities.Role;
import net.dv8tion.jda.api.events.interaction.command.SlashCommandInteractionEvent;
import net.dv8tion.jda.api.events.message.MessageReceivedEvent;
import net.dv8tion.jda.api.events.session.ReadyEvent;
import net.dv8tion.jda.api.hooks.ListenerAdapter;
import net.dv8tion.jda.api.interactions.commands.OptionMapping;
import net.dv8tion.jda.api.interactions.commands.OptionType;
import net.dv8tion.jda.api.interactions.commands.build.Commands;
import net.dv8tion.jda.api.interactions.commands.build.SubcommandData;
import net.dv8tion.jda.api.requests.GatewayIntent;
import net.dv8tion.jda.api.utils.FileUpload;

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.nio.file.attribute.AclEntry;
import java.nio.file.attribute.AclEntryPermission;
import java.nio.file.attribute.AclEntryType;
import java.nio.file.attribute.AclFileAttributeView;
import java.nio.file.attribute.PosixFilePermissions;
import java.nio.file.attribute.UserPrincipal;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.Collection;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.*;

/**
 * Listener JDA e coordenador central do líder (escrita durável, selagem, replicação e recuperação).
 *
 * PAPEL NO SISTEMA:
 * - Recebe registos no canal `#arquivo` e via slash commands (`/registar`, `/rajada`), grava com fsync
 *   em `registos.log`, sela e cifra chunks (ChunkCrypto) e inicia a escrita replicada em R_ATUAL réplicas.
 * - Aloja o PubSubHub WebSocket e encaminha heartbeats, ACKs, inventários, manifestos, DATA e POSSE.
 * - No Sprint E2-04, integra o Reconciler (manutenção periódica de R, excesso, posse e manifesto) e o
 *   Recovery (recuperação parcial via `/recuperar` e recuperação total automática no arranque sem `catalogo.txt`).
 *
 * MODELO DE THREADS E CONCORRÊNCIA:
 * - Threads JDA (comandos/mensagens), threads WebSocket do PubSubHub, scheduler de selagem/timeouts,
 *   thread do Reconciler e threads dedicadas para `/rajada` e `/recuperar`.
 * - O log e o chunk aberto usam métodos `synchronized`; Catalog e ReplicaRegistry usam os seus próprios monitores.
 */
public class LeaderBot extends ListenerAdapter {

    private static final String ROLE_ADMIN = "admin-arquivo";
    private static final String CHANNEL_ARQUIVO = "arquivo";

    private static final Path BASE_DIR = resolveBaseDir();
    private static long currentLsn = 0; // Controlo do último número de sequência do log
    private static ChunkCrypto crypto;  // Instância de cifra para selar os blocos

    // Controlo em memória do Chunk Aberto e agendamento de selagem por tempo
    private static final List<Chunk.RecordEntry> openChunkRecords = new ArrayList<>();
    private static long openChunkByteSize = 0;
    private static ScheduledExecutorService scheduler;
    private static ScheduledFuture<?> sealTask;

    // Componentes do Sprint 3
    private static ReplicaRegistry registry;
    private static Catalog catalog;
    private static PubSubHub hub;
    private static Reconciler reconciler;
    private static Recovery recovery;

    // Controlo de envios STORE pendentes por chunk: chunkId -> Set<replicaId>
    private static final Map<String, Set<String>> storesPendentes = new ConcurrentHashMap<>();
    // Réplicas já tentadas por chunk (para excluir nas rondas seguintes): chunkId -> Set<replicaId>
    private static final Map<String, Set<String>> replicasTentadas = new ConcurrentHashMap<>();

    public LeaderBot() {
        initMasterKeyAndStorage();//cria ou inicializa a master key e a pasta de selados
        recoverLsnFromFile(); //verifica o fiecheiro de registos.log para ver o ultimo lsn
        registry = new ReplicaRegistry(LeaderBot::logEvent);//cria o registo das replicas que ele ja conhece, que estao no ficheiro de replicas.txt criado no hub
        catalog = new Catalog(BASE_DIR); //cria o catalogo de chunks se nao tiver ou arranca se ja tiver
        boolean precisaRecuperacaoTotal = !Files.exists(BASE_DIR.resolve("catalogo.txt"))
                && Files.exists(BASE_DIR.resolve("master.key"));
        initScheduler(); //inicia o agendador de selagem de chunks depois dos 5 segundos
        initHub(); //inicia o hub (intermediario) que também é o lider
        recovery = new Recovery(BASE_DIR, catalog, registry, hub, crypto, LeaderBot::logEvent);
        reconciler = new Reconciler(BASE_DIR, catalog, registry, hub, crypto, LeaderBot::logEvent);
        if (precisaRecuperacaoTotal) {
            if (recovery.recuperarTudo(reconciler)) {
                recoverLsnFromFile();
            }
        }
        reconciler.iniciar();
    }

    private static Path resolveBaseDir() {
        Path p1 = Paths.get("Sprints/E2-TP1/tpf-lider");
        if (Files.isDirectory(p1)) return p1;
        Path p2 = Paths.get("Sprints/E2-TP2/tpf-lider");
        if (Files.isDirectory(p2)) return p2;
        return Paths.get(".");
    }

    // Verifica e gera a master.key (32 bytes) no primeiro arranque e cria a pasta selados/
    private static synchronized void initMasterKeyAndStorage() {
        try {
            Files.createDirectories(BASE_DIR.resolve("selados"));
            Path mkPath = BASE_DIR.resolve("master.key");
            byte[] mkBytes;

            if (!Files.exists(mkPath)) {
                mkBytes = new byte[32];
                new SecureRandom().nextBytes(mkBytes);
                Files.write(mkPath, mkBytes, StandardOpenOption.CREATE_NEW);
                restrictToOwnerOnly(mkPath);
                logEvent("MASTER_KEY", "Gerada nova master.key de 32 bytes");
            } else {
                mkBytes = Files.readAllBytes(mkPath);
                if (mkBytes.length != 32) {
                    System.err.println("ERRO FATAL: master.key tem " + mkBytes.length + " bytes (esperado 32).");
                    System.exit(1);
                }
            }
            crypto = new ChunkCrypto(mkBytes, 1);
        } catch (IOException e) {
            throw new RuntimeException("Erro ao inicializar master.key ou pastas: " + e.getMessage(), e);
        }
    }

    private static void restrictToOwnerOnly(Path path) { //restringir o acesso a master.key apenas para o dono
        try {
            if (FileSystems.getDefault().supportedFileAttributeViews().contains("posix")) {
                Files.setPosixFilePermissions(path, PosixFilePermissions.fromString("r--------"));
            } else {
                AclFileAttributeView aclView = Files.getFileAttributeView(path, AclFileAttributeView.class);
                if (aclView != null) {
                    UserPrincipal owner = aclView.getOwner();
                    AclEntry entry = AclEntry.newBuilder()
                            .setType(AclEntryType.ALLOW)
                            .setPrincipal(owner)
                            .setPermissions(EnumSet.allOf(AclEntryPermission.class))
                            .build();
                    aclView.setAcl(Collections.singletonList(entry));
                } else {
                    File f = path.toFile();
                    f.setReadOnly();
                }
            }
        } catch (Exception e) {
            System.err.println("Aviso ao ajustar permissões de master.key: " + e.getMessage());
        }
    }

    // Lê o registos.log existente no arranque para continuar o LSN sem repetições nem saltos.
    private static synchronized void recoverLsnFromFile() {
        Path logPath = BASE_DIR.resolve("registos.log");
        if (!Files.exists(logPath)) return;
        try {
            List<String> lines = Files.readAllLines(logPath, StandardCharsets.UTF_8);
            for (String line : lines) {
                if (line.isBlank()) continue;
                String[] parts = line.split(";", 2);
                if (parts.length > 0) {
                    try {
                        long lsn = Long.parseLong(parts[0].trim());
                        if (lsn > currentLsn) currentLsn = lsn;
                    } catch (NumberFormatException ignored) {}
                }
            }
            System.out.println("Recuperação concluída. LSN atual a partir de registos.log: " + currentLsn);
        } catch (IOException e) {
            System.err.println("Erro ao ler registos.log: " + e.getMessage());
        }
    }

    private static synchronized void initScheduler() {//agengador para atualizar o estado a cada 1 segundo
       //tem o 2 proque é uma pool de threads, serve tambem para a thread que disapara os timeouts de 4 segundos das rondas store
        scheduler = Executors.newScheduledThreadPool(2, r -> {
            Thread t = new Thread(r, "tpf-scheduler");
            t.setDaemon(true);
            return t;
        });
        // Tarefa periódica para atualizar estados VIVA -> SUSPEITA -> MORTA
        scheduler.scheduleAtFixedRate(() -> registry.atualizarEstados(System.currentTimeMillis()),
                1000, 1000, TimeUnit.MILLISECONDS);
    }

    private static void initHub() {
        hub = new PubSubHub(
                Wire.PORTO,
                BASE_DIR,
                LeaderBot::processarMensagemLider,//processa as mensagens do seu topico, este é o callback
                (id, ev) -> registry.registarOuAtualizar(id),//registar ou atualizar o estado das replicas
                LeaderBot::logEvent //ficheiro de log do lider
        );
        hub.start();
    }

    // Regista eventos operacionais em eventos-lider.txt (instante;evento;detalhe).
    private static synchronized void logEvent(String evento, String detalhe) {
        String linha = System.currentTimeMillis() + ";" + evento + ";" + detalhe + "\n";
        try {
            Files.write(BASE_DIR.resolve("eventos-lider.txt"), linha.getBytes(StandardCharsets.UTF_8),
                    StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        } catch (IOException e) {
            System.err.println("Erro ao escrever em eventos-lider.txt: " + e.getMessage());
        }
    }

    // Receção de Mensagens do Tópico 'tpf-lider' (HB, INVENTARIO, ACK)
    private static void processarMensagemLider(String replicaAutenticada, String payload) {
        // O ID autenticado vem da sessão WebSocket, não do texto do payload.
        try {
            if (payload.startsWith("HB;")) {
                String[] p = payload.split(";", -1);
                if (p.length >= 7 && replicaAutenticada.equals(p[1])) {
                    long usados = Long.parseLong(p[4]);
                    long quota = Long.parseLong(p[3]);
                    registry.onHeartbeat(replicaAutenticada, usados, quota);
                }
            } else if (payload.startsWith("INVENTARIO;")) {
                Wire.InventarioMsg inv = Wire.InventarioMsg.decode(payload);
                if (!replicaAutenticada.equals(inv.replica)) return;
                if (recovery != null && recovery.isEmRecuperacaoTotal()) {
                    recovery.onInventarioResposta(replicaAutenticada, inv);
                } else {
                    if (reconciler != null) reconciler.onInventario(replicaAutenticada, inv.chunkIds);
                    if (recovery != null) recovery.recolherInventario(replicaAutenticada, inv);
                }
                logEvent("INVENTARIO", replicaAutenticada + " chunks=" + inv.chunkIds.size());
            } else if (payload.startsWith("DATA;")) {
                Wire.DataMsg data = Wire.DataMsg.decode(payload);
                if (recovery != null) recovery.onDataResposta(replicaAutenticada, data);
            } else if (payload.startsWith("MANIFESTO;")) {
                Wire.ManifestoMsg manifesto = Wire.ManifestoMsg.decode(payload);
                if (manifesto != null) recovery.recolherManifesto(manifesto);
                if (manifesto != null) recovery.onManifestoResposta(replicaAutenticada, manifesto);
            } else if (payload.startsWith("POSSE;")) {
                Wire.PosseMsg posse = Wire.PosseMsg.decode(payload);
                if (reconciler != null) reconciler.processarPosse(posse, replicaAutenticada);
            } else if (payload.startsWith("ACK;")) {
                // ACK;<id>;<chunkId>;<sha256>
                String[] p = payload.split(";");
                if (p.length < 4) return;
                String idMsg = p[1];
                String chunkId = p[2];
                String sha256 = p[3];

                // Validação 1: ID na mensagem == ID autenticado na ligação
                // se o id da mensagem (id da replica) nao for igual ao id autenticado (replica autenticada)
                if (!replicaAutenticada.equals(idMsg)) {
                    logEvent("ACK-REJEITADO", chunkId + " " + idMsg + " id_forjado_por_" + replicaAutenticada);
                    System.err.println("[ACK-REJEITADO] ID forjado: " + idMsg + " na ligação de " + replicaAutenticada);
                    return;
                }

                // Validação 2: Hash SHA-256 == chunkId
                if (!chunkId.equalsIgnoreCase(sha256)) {
                    logEvent("ACK-REJEITADO", chunkId + " " + replicaAutenticada + " hash_invalido");
                    System.err.println("[ACK-REJEITADO] Hash inválido de " + replicaAutenticada + " para " + chunkId);
                    return;
                }

                // Validação 3: Esta réplica recebeu realmente o STORE deste chunk
                Set<String> pendentes = storesPendentes.get(chunkId);
                if (pendentes == null || !pendentes.remove(replicaAutenticada)) {
                    logEvent("ACK-REJEITADO", chunkId + " " + replicaAutenticada + " store_nao_solicitado");
                    System.err.println("[ACK-REJEITADO] ACK não solicitado de " + replicaAutenticada + " para " + chunkId);
                    return;
                }

                Catalog.EntradaCatalogo entrada = catalog.get(chunkId);//nova entrada no catalogo para atualizar o mesmo
                if (entrada != null) {
                    registry.confirmarReserva(replicaAutenticada, entrada.tamanho); //confirma a reserva do chunk, ou seja, diminui os resevrados e aumenta os usados
                    logEvent("ACK", chunkId + " " + replicaAutenticada);
                    boolean tornouDuravel = catalog.confirmar(chunkId, replicaAutenticada); //se ficou durvael, atualiza-se o catalogo
                    if (tornouDuravel) {
                        logEvent("DURAVEL", chunkId);
                        System.out.println("[DURAVEL] Chunk " + chunkId.substring(0, 12) + "... atingiu quórum!");
                    }
                    if (reconciler != null) {
                        reconciler.conclusaoReparacao(true);
                        reconciler.marcarCatalogoMudou();
                    }
                }
            }
        } catch (Exception e) {
            System.err.println("Erro ao processar mensagem de " + replicaAutenticada + ": " + e.getMessage());
        }
    }

    // Método centralizado de escrita durável (atribui LSN, escreve no log, força fsync e adiciona ao chunk).
    public static synchronized long registarDuravel(String autor, String canal, String texto) {
        currentLsn++;
        long instante = System.currentTimeMillis();
        String textoBase64 = Base64.getEncoder().encodeToString(texto.getBytes(StandardCharsets.UTF_8));
        String linha = currentLsn + ";" + instante + ";" + autor + ";" + canal + ";" + textoBase64 + "\n";

        Path logPath = BASE_DIR.resolve("registos.log");
        // O registo é forçado ao disco antes de ser adicionado ao chunk em memória.
        try (FileChannel channel = FileChannel.open(logPath, StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.APPEND)) {
            channel.write(ByteBuffer.wrap(linha.getBytes(StandardCharsets.UTF_8)));
            channel.force(true); // Força o fsync físico para o disco antes de prosseguir
        } catch (IOException e) {
            throw new RuntimeException("Erro crítico no fsync de registos.log: " + e.getMessage(), e);
        }

        logEvent("REGISTO", "lsn=" + currentLsn + ", autor=" + autor);
        addToOpenChunk(new Chunk.RecordEntry(currentLsn, instante, autor, canal, textoBase64));
        return currentLsn;
    }

    // Adiciona registos ao chunk aberto e gere a selagem por tamanho ou tempo (SELAGEM_MS).
    private static synchronized void addToOpenChunk(Chunk.RecordEntry entry) {
        if (openChunkRecords.isEmpty()) {
            sealTask = scheduler.schedule(LeaderBot::sealOpenChunk, Wire.SELAGEM_MS, TimeUnit.MILLISECONDS);
        }

        openChunkRecords.add(entry);
        openChunkByteSize += entry.toLine().getBytes(StandardCharsets.UTF_8).length + 1;

        if (openChunkByteSize >= Wire.CHUNK_MAX_BYTES) {
            if (sealTask != null) sealTask.cancel(false);
            sealOpenChunk();
        }
    }

    // Sela o chunk aberto, aplica padding, cifra com ChunkCrypto e guarda em selados/.
    private static synchronized void sealOpenChunk() {
        if (openChunkRecords.isEmpty()) return;

        if (sealTask != null) {
            sealTask.cancel(false);
            sealTask = null;
        }

        try {
            long lsnDe = openChunkRecords.get(0).lsn;
            long lsnAte = openChunkRecords.get(openChunkRecords.size() - 1).lsn;

            // Este método pode correr no scheduler ou após um registo que excedeu o limite.
            byte[] serialized = Chunk.serialize(openChunkRecords, Wire.PAD_BYTES);
            ChunkCrypto.Sealed sealed = crypto.seal(serialized);

            Path seladosDir = BASE_DIR.resolve("selados");
            Path tmpBin = seladosDir.resolve(sealed.id + ".bin.tmp");
            Path binFile = seladosDir.resolve(sealed.id + ".bin");
            Files.write(tmpBin, sealed.ciphertext, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
            Files.move(tmpBin, binFile, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);

            String headerContent = sealed.keyVersion + ";" +
                    Base64.getEncoder().encodeToString(sealed.salt) + ";" +
                    Base64.getEncoder().encodeToString(sealed.nonce);
            Path tmpHdr = seladosDir.resolve(sealed.id + ".hdr.tmp");
            Path hdrFile = seladosDir.resolve(sealed.id + ".hdr");
            Files.write(tmpHdr, headerContent.getBytes(StandardCharsets.UTF_8), StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
            Files.move(tmpHdr, hdrFile, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);

            long tamanho = sealed.ciphertext.length;
            logEvent("SELADO", "chunkId=" + sealed.id + ", lsnDe=" + lsnDe + ", lsnAte=" + lsnAte + ", tamanho=" + tamanho);
            System.out.println("CHUNK SELADO: " + sealed.id + " [LSN " + lsnDe + ".." + lsnAte + "]");

            openChunkRecords.clear();
            openChunkByteSize = 0;

            // Sprint 3: Entra no catálogo e inicia replicação
            catalog.adicionar(sealed.id, lsnDe, lsnAte, tamanho);
            reconciler.gerarDesafiosChunk(sealed);
            String hdrB64 = Base64.getEncoder().encodeToString(headerContent.getBytes(StandardCharsets.UTF_8));
            String binB64 = Base64.getEncoder().encodeToString(sealed.ciphertext);

            replicasTentadas.put(sealed.id, ConcurrentHashMap.newKeySet()); //vai ver as que ja foram escolhidas em rondas anteriores
            storesPendentes.put(sealed.id, ConcurrentHashMap.newKeySet()); 
            executarRondaColocacao(sealed.id, tamanho, hdrB64, binB64, 1);//começar a primeira ronda do store
        } catch (Exception e) {
            System.err.println("Erro ao selar chunk: " + e.getMessage());
            logEvent("ERRO", "Falha ao selar chunk: " + e.getMessage());
        }
    }

    /**
     * Envia um STORE de reparação para uma réplica escolhida pelo Reconciler e agenda libertação
     * da reserva caso o ACK não chegue dentro de ACK_TIMEOUT_MS.
     * Onde é utilizado: Reconciler.repararSubreplicados().
     */
    public static void enviarStoreReparacao(String chunkId, long tamanho, String replica,
                                             String hdrB64, String binB64) {
        Set<String> pendentes = storesPendentes.computeIfAbsent(chunkId, k -> ConcurrentHashMap.newKeySet());
        pendentes.add(replica);
        logEvent("STORE", chunkId + " -> " + replica);
        hub.publish(Wire.topicReplica(replica), "STORE;" + chunkId + ";" + hdrB64 + ";" + binB64);
        scheduler.schedule(() -> {
            if (pendentes.remove(replica)) {
                registry.libertar(replica, tamanho);
                reconciler.conclusaoReparacao(false);
            }
        }, Wire.ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
    }

    // Executa uma ronda de colocação do chunk nas réplicas escolhidas pelo Placement
    private static void executarRondaColocacao(String chunkId, long tamanho, String hdrB64, String binB64, int ronda) {
        Set<String> confirmadas = catalog.copias(chunkId); //obtem as replicas que ja tem esse chunk
        int emFalta = Wire.R_ATUAL - confirmadas.size(); //calcula quantas replicas faltam para o fator de replicação
        if (emFalta <= 0) return;

        if (ronda > Wire.MAX_RONDAS) {
            if (confirmadas.size() < Wire.R_ATUAL) {
                logEvent("SUBREPLICADO", chunkId + " " + confirmadas.size() + "/" + Wire.R_ATUAL); //se nao atingir o fator de replicação ate ao final das 3 rondas, entao é subreplicado (mesmo se for duravel)
            }
            return;
        }

        logEvent("RONDA", chunkId + " " + ronda);
        Set<String> tentadas = replicasTentadas.computeIfAbsent(chunkId, k -> ConcurrentHashMap.newKeySet());
        // reserveAndChoose atualiza as reservas antes de esta thread publicar STORE.
        List<String> escolhidas = registry.reserveAndChoose(chunkId, tamanho, emFalta, tentadas);

        if (confirmadas.size() + escolhidas.size() < Wire.R_ATUAL) {
            logEvent("SUBREPLICADO", chunkId + " " + (confirmadas.size() + escolhidas.size()) + "/" + Wire.R_ATUAL);
        }

        if (escolhidas.isEmpty()) return; // se nao houver suficientes para

        Set<String> pendentes = storesPendentes.computeIfAbsent(chunkId, k -> ConcurrentHashMap.newKeySet());
        String msgStore = "STORE;" + chunkId + ";" + hdrB64 + ";" + binB64; //manda um store para as restantes replicas

        for (String repId : escolhidas) { //para cada replica escolhida
            tentadas.add(repId); //adiciona essa replica a tentada para evitar ser escolhida noutra ronda
            pendentes.add(repId); //adiciona eesa replica a lista de pendentes
            logEvent("STORE", chunkId + " -> " + repId);
            hub.publish(Wire.topicReplica(repId), msgStore); //publica a mensagem de store
        }

        // Agenda verificação ao fim de ACK_TIMEOUT_MS
        scheduler.schedule(() -> {
            for (String repId : escolhidas) {
                if (pendentes.remove(repId)) {
                    registry.libertar(repId, tamanho); //liberta o tamanho do reservados
                }
            }
            Set<String> atuais = catalog.copias(chunkId);//obtem as copias do cunks que enviaram realmente o ack
            if (atuais.size() < Wire.R_ATUAL) {
                executarRondaColocacao(chunkId, tamanho, hdrB64, binB64, ronda + 1); //se continuar a faltar, faz recursivamente ate atingir o fator de replicação ou o numero maximo de rondas
            }
        }, Wire.ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
    }

    @Override
    public void onReady(ReadyEvent event) {
        System.out.println("LeaderBot online como: " + event.getJDA().getSelfUser().getAsTag());

        // Flag recomendada pelo docente para evitar exceder o rate limit diário (200 updates/dia) do Discord
        boolean registar = Boolean.getBoolean("tpf.registarComandos")
                || Boolean.parseBoolean(System.getenv().getOrDefault("REGISTAR_COMANDOS", "false"));

        if (!registar) {
            System.out.println("ℹ️ Registo de Slash Commands ignorado (a usar comandos em cache do Discord para poupar plafond).");
            System.out.println("ℹ️ Para forçar atualização de comandos, arranca com: -Dtpf.registarComandos=true");
            return;
        }

        List<Guild> guilds = event.getJDA().getGuilds();
        if (guilds.isEmpty()) {
            System.out.println("AVISO: O bot ainda não pertence a nenhum servidor. Adiciona o bot usando o URL de OAuth2!");
            return;
        }

        for (Guild guild : guilds) {
            System.out.println("A registar Slash Commands na Guild: " + guild.getName() + " (ID: " + guild.getId() + ")...");
            guild.updateCommands().addCommands(
                    // 1. /registar <texto>
                    Commands.slash("registar", "Regista uma mensagem no log do líder")
                            .addOption(OptionType.STRING, "texto", "Texto da mensagem a registar", true),

                    // 2. /estado
                    Commands.slash("estado", "Mostra o estado do líder, das réplicas e blocos"),

                    Commands.slash("config", "Configuração do sistema (ex: fator de replicação R)")
                            .addSubcommands(new SubcommandData("r", "Define o fator de replicação R")
                                    .addOption(OptionType.STRING, "n", "Novo valor para o fator R (inteiro >= 1)", true)),

                    // 4. /recuperar <de> <ate>
                    Commands.slash("recuperar", "Recupera os registos num intervalo de LSN")
                            .addOption(OptionType.INTEGER, "de", "LSN inicial", true)
                            .addOption(OptionType.INTEGER, "ate", "LSN final", true),

                    // 5. /replica-token
                    Commands.slash("replica-token", "Gera um token de uso único para registo de réplica"),

                    // 6. /replica-remover <id>
                    Commands.slash("replica-remover", "Remove uma réplica do sistema")
                            .addOption(OptionType.STRING, "id", "Identificador da réplica (ex: A, B)", true),

                    // 7. /rajada <n> <intervaloMs>
                    Commands.slash("rajada", "Injeta uma rajada de registos sintéticos para testes de carga")
                            .addOption(OptionType.INTEGER, "n", "Número de registos a injetar", true)
                            .addOption(OptionType.INTEGER, "intervaloms", "Intervalo entre registos em milissegundos", true)
            ).queue(
                    success -> System.out.println("Slash Commands registados com sucesso na Guild: " + guild.getName()),
                    error -> System.err.println("Erro ao registar comandos na Guild " + guild.getName() + ": " + error.getMessage())
            );
        }
    }

    // Tratamento de Slash Commands
    @Override
    public void onSlashCommandInteraction(SlashCommandInteractionEvent event) {
        String cmd = event.getName();

        // 1. Verificação de permissões para comandos de administração
        if (isRestrictedCommand(cmd)) {
            Member member = event.getMember();
            if (member == null || !hasAdminRole(member)) {
                event.reply("❌ Acesso recusado: o comando `/" + cmd + "` está restrito a membros com o papel `" + ROLE_ADMIN + "`.")
                        .setEphemeral(true)
                        .queue();
                return;
            }
        }

        // 2. Processamento e validação de argumentos por comando
        switch (cmd) {
            case "registar" -> {
                OptionMapping optTexto = event.getOption("texto");
                String texto = optTexto != null ? optTexto.getAsString().trim() : "";
                if (texto.isEmpty()) {
                    event.reply("❌ Argumento inválido: o texto não pode estar vazio.").setEphemeral(true).queue();
                    return;
                }
                long assignedLsn = registarDuravel(event.getUser().getName(), "discord-slash", texto);
                event.reply("✅ Registo gravado com sucesso! LSN atribuído: **" + assignedLsn + "**").queue();
            }

            case "estado" -> {
                registry.atualizarEstados(System.currentTimeMillis()); // função que atualiza o estado mais recente das replicas
                List<ReplicaRegistry.InfoReplica> reps = registry.snapshot(); // tira um snapshot a esse estado atual
                Collection<Catalog.EntradaCatalogo> chunks = catalog.todas(); //retorna as entradas do catalogo para saber o numero de chunks

                int selados = 0, duraveis = 0, subreplicados = 0;
                int menosR = 0, igualR = 0, maisR = 0;
                Map<String, Integer> chunksPorReplica = new HashMap<>();

                for (Catalog.EntradaCatalogo c : chunks) {
                    if (c.estado == Catalog.EstadoChunk.SELADO) selados++;
                    else duraveis++;
                    if (c.replicas.size() < Wire.R_ATUAL) subreplicados++;
                    int copiasNaoMortas = catalog.copiasNaoMortas(c.chunkId, registry).size();
                    if (copiasNaoMortas < Wire.R_ATUAL) menosR++;
                    else if (copiasNaoMortas == Wire.R_ATUAL) igualR++;
                    else maisR++;
                    for (String rId : c.replicas) {
                        chunksPorReplica.merge(rId, 1, Integer::sum);
                    }
                }

                StringBuilder sb = new StringBuilder("📊 **Estado do Sistema (R=" + Wire.R_ATUAL + ", Quórum=" + Wire.quorumDuravel(Wire.R_ATUAL) + ")**\n");
                sb.append("**Chunks:** Total=").append(chunks.size())
                  .append(" | `SELADO`=").append(selados)
                  .append(" | `DURAVEL`=").append(duraveis)
                  .append(" | <R=").append(menosR)
                  .append(" | =R=").append(igualR)
                  .append(" | >R=").append(maisR)
                  .append(" | Subreplicados=").append(subreplicados)
                  .append("\n**Manifesto:** v").append(reconciler.getVersaoManifesto())
                  .append(" | Reparações em curso=").append(reconciler.getReparacoesEmCurso()).append("\n\n");

                sb.append("**Réplicas (" + reps.size() + "):**\n");
                if (reps.isEmpty()) {
                    sb.append("_Nenhuma réplica ativa._\n");
                } else {
                    for (ReplicaRegistry.InfoReplica r : reps) {
                        int nChunks = chunksPorReplica.getOrDefault(r.id, 0);
                        sb.append("- **").append(r.id).append("**: `").append(r.monitor.getEstado())
                          .append("` | Ocupação: ").append(r.usados).append("/").append(r.quota).append(" B")
                          .append(" (Reservados: ").append(r.reservados).append(" B)")
                          .append(" | Chunks: ").append(nChunks).append("\n");
                    }
                }
                event.reply(sb.toString()).queue();
            }

            case "config" -> {
                String sub = event.getSubcommandName();
                String rawVal = null;
                if ("r".equalsIgnoreCase(sub)) {
                    OptionMapping optN = event.getOption("n");
                    if (optN != null) rawVal = optN.getAsString().trim();
                } else {
                    OptionMapping optR = event.getOption("r");
                    if (optR != null) rawVal = optR.getAsString().trim();
                }

                if (rawVal == null || rawVal.isEmpty()) {
                    event.reply("❌ Argumento ausente: indique o valor de R.").setEphemeral(true).queue();
                    return;
                }

                long n;
                try {
                    n = Long.parseLong(rawVal);
                } catch (NumberFormatException e) {
                    event.reply("❌ Argumento inválido: '" + rawVal + "' não é um número inteiro válido. O fator R deve ser >= 1.").setEphemeral(true).queue();
                    return;
                }

                if (n <= 0) {
                    event.reply("❌ Argumento inválido: o fator de replicação R deve ser um número inteiro >= 1.").setEphemeral(true).queue();
                    return;
                }
                Wire.R_ATUAL = (int) n;
                reconciler.marcarCatalogoMudou();
                event.reply("✅ Fator de replicação alterado para R=" + n + ". O reconciliador fará a convergência.").queue();
            }

            case "recuperar" -> {
                OptionMapping optDe = event.getOption("de");
                OptionMapping optAte = event.getOption("ate");
                if (optDe == null || optAte == null) {
                    event.reply("❌ Argumentos ausentes: indique 'de' e 'ate'.").setEphemeral(true).queue();
                    return;
                }
                long de = optDe.getAsLong();
                long ate = optAte.getAsLong();

                if (de < 0 || ate < 0) {
                    event.reply("❌ Argumento inválido: os valores de LSN devem ser não-negativos.").setEphemeral(true).queue();
                    return;
                }
                if (de > ate) {
                    event.reply("❌ Argumento inválido: 'de' (" + de + ") não pode ser maior que 'ate' (" + ate + ").").setEphemeral(true).queue();
                    return;
                }
                event.deferReply().queue();
                new Thread(() -> {
                    List<Chunk.RecordEntry> regs = recovery.recuperar(de, ate);
                    if (regs.isEmpty()) {
                        event.getHook().sendMessage("⚠️ Nenhum registo recuperado no intervalo " + de + "-" + ate + ".\n" +
                                recovery.getResumoRecuperacao()).queue();
                    } else {
                        String texto = regs.stream().map(Chunk.RecordEntry::toLine)
                                .reduce((a, b) -> a + "\n" + b).orElse("");
                        if (texto.length() <= 1800) {
                            event.getHook().sendMessage("✅ Recuperados " + regs.size() + " registos:\n```text\n" + texto +
                                    "\n```\n" + recovery.getResumoRecuperacao()).queue();
                        } else {
                            byte[] anexo = texto.getBytes(StandardCharsets.UTF_8);
                            event.getHook().sendMessage("✅ Recuperados " + regs.size() + " registos (" + de + ".." + ate + ").\n" +
                                    recovery.getResumoRecuperacao())
                                    .addFiles(FileUpload.fromData(anexo, "recuperacao-" + de + "-" + ate + ".txt"))
                                    .queue();
                        }
                    }
                }, "tpf-recuperar").start();
            }

            case "replica-token" -> {
                String token = hub.gerarToken();
                event.reply("🔑 **Token de registo gerado (uso único, válido por 10 min):**\n`" + token + "`")
                        .setEphemeral(true).queue();
            }

            case "replica-remover" -> {
                OptionMapping optId = event.getOption("id");
                String id = optId != null ? optId.getAsString().trim() : "";
                if (id.isEmpty()) {
                    event.reply("❌ Argumento inválido: indique o identificador da réplica a remover.").setEphemeral(true).queue();
                    return;
                }
                registry.removerReplica(id); //chama a função que remove a replica do ficheiro 
                boolean existia = hub.revogarReplica(id); // remove a ligação da replica ao hub, alem de remover os seus ficheiros de chave privada e publica
                logEvent("REPLICA-REMOVIDA", id);
                event.reply(existia
                        ? "🗑️ Réplica **" + id + "** removida de `replicas.txt`, desligada e excluída da colocação."
                        : "⚠️ Réplica **" + id + "** não estava em `replicas.txt`, mas foi marcada como excluída.").queue();
            }

            case "rajada" -> {
                OptionMapping optN = event.getOption("n");
                OptionMapping optIntervalo = event.getOption("intervaloms");
                if (optN == null || optIntervalo == null) {
                    event.reply("❌ Argumentos ausentes: indique 'n' e 'intervaloMs'.").setEphemeral(true).queue();
                    return;
                }
                long n = optN.getAsLong();
                long intervaloMs = optIntervalo.getAsLong();

                if (n <= 0) {
                    event.reply("❌ Argumento inválido: 'n' deve ser maior que 0.").setEphemeral(true).queue();
                    return;
                }
                if (intervaloMs < 0) {
                    event.reply("❌ Argumento inválido: 'intervaloMs' não pode ser negativo.").setEphemeral(true).queue();
                    return;
                }
                String autor = event.getUser().getName();
                event.reply("🚀 Rajada de " + n + " registos iniciada...").queue();
                new Thread(() -> {
                    for (int i = 1; i <= n; i++) {
                        String payload = "Registo sintético #" + i + " " + "X".repeat(200);
                        registarDuravel(autor, "rajada", payload);
                        if (intervaloMs > 0) {
                            try { Thread.sleep(intervaloMs); } catch (InterruptedException ignored) {}
                        }
                    }
                    System.out.println("Rajada de " + n + " registos concluída com sucesso.");
                    event.getHook().sendMessage("✅ Rajada de **" + n + "** registos concluída!").queue();
                }).start();
            }

            default -> event.reply("Comando desconhecido: " + cmd).setEphemeral(true).queue();
        }
    }

    // Tratamento de mensagens no canal de texto #arquivo
    @Override
    public void onMessageReceived(MessageReceivedEvent event) {
        // Ignora mensagens de outros bots (inclusive as do próprio LeaderBot)
        if (event.getAuthor().isBot()) return;

        // Apenas escuta no canal denominado "arquivo"
        if (!CHANNEL_ARQUIVO.equalsIgnoreCase(event.getChannel().getName())) return;

        String conteudo = event.getMessage().getContentRaw();
        String autor = event.getAuthor().getName();

        System.out.println("Mensagem em #" + CHANNEL_ARQUIVO + " detetada: '" + conteudo + "' [Autor: " + autor + "]");

        long assignedLsn = registarDuravel(autor, "#" + CHANNEL_ARQUIVO, conteudo);
        event.getMessage().reply("✅ Mensagem gravada no arquivo durável (LSN: **" + assignedLsn + "**)").queue();
    }

    private boolean isRestrictedCommand(String cmd) {
        return "config".equalsIgnoreCase(cmd)
                || "replica-token".equalsIgnoreCase(cmd)
                || "replica-remover".equalsIgnoreCase(cmd)
                || "rajada".equalsIgnoreCase(cmd);
    }

    private boolean hasAdminRole(Member member) {
        for (Role role : member.getRoles()) {
            if (ROLE_ADMIN.equalsIgnoreCase(role.getName())) return true;
        }
        return false;
    }

    // Leitura segura do Token do Bot (Ambiente -> ficheiro local -> System Property)
    private static String resolveToken(String[] args) {
        if (args.length > 0 && !args[0].isBlank()) return args[0].trim();

        String envToken = System.getenv("DISCORD_TOKEN");
        if (envToken != null && !envToken.isBlank()) return envToken.trim();

        String envBotToken = System.getenv("BOT_TOKEN");
        if (envBotToken != null && !envBotToken.isBlank()) return envBotToken.trim();

        String propToken = System.getProperty("tpf.token");
        if (propToken != null && !propToken.isBlank()) return propToken.trim();

        File[] locais = new File[] {
                new File("token.txt"),
                new File("bot.token"),
                new File("Sprints/E2-TP1/tpf-lider/token.txt"),
                new File("Sprints/E2-TP1/tpf-lider/bot.token"),
                new File(".env")
        };

        for (File f : locais) {
            if (f.exists()) {
                try {
                    String str = Files.readString(f.toPath(), StandardCharsets.UTF_8).trim();
                    if (!str.isBlank()) return str;
                } catch (IOException ignored) {}
            }
        }

        return null;
    }

    public static void main(String[] args) {
        String token = resolveToken(args);
        if (token == null) {
            System.err.println("ERRO: Token do bot não encontrado!");
            System.err.println("Configura o token através de uma das opções seguintes:");
            System.err.println("  1. Ficheiro 'token.txt' na raiz ou em Sprints/E2-TP1/tpf-lider/token.txt");
            System.err.println("  2. Variável de ambiente: DISCORD_TOKEN");
            System.err.println("  3. Argumento da linha de comandos: java ... tpf.LeaderBot <TOKEN>");
            System.err.println("  4. Propriedade de sistema: -Dtpf.token=<TOKEN>");
            System.exit(1);
        }

        try {
            System.out.println("A iniciar LeaderBot...");
            JDABuilder.createDefault(token)//inicia coisas do JDA
                    .enableIntents(GatewayIntent.MESSAGE_CONTENT)//permite ler o conteúdo das mensagens
                    .addEventListeners(new LeaderBot())//adiciona o LeaderBot como ouvinte de eventos
                    .build();
        } catch (Exception e) {
            System.err.println("Falha ao iniciar o LeaderBot: " + e.getMessage());
            e.printStackTrace();
        }
    }
}
