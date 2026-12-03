package tpf;

import org.java_websocket.WebSocket;
import org.java_websocket.handshake.ClientHandshake;
import org.java_websocket.server.WebSocketServer;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.security.*;
import java.security.spec.X509EncodedKeySpec;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BiConsumer;

/**
 * Servidor WebSocket alojado no processo do líder.
 * LeaderBot chama publish() e recebe callbacks para mensagens destinadas ao líder, no caso sao as mensaggens do tipo store por exemplo;
 * os handlers onOpen/onMessage/onClose são executados pelas threads do servidor.
 * O estado de cada ligação é guardado em Sessao.
 */
public final class PubSubHub extends WebSocketServer {

    private enum EstadoLigacao {
        NOVA, DESAFIADA, AUTENTICADA
    }

    private static final class Sessao {
        EstadoLigacao estado = EstadoLigacao.NOVA; // nova mensagem recebida
        String replicaId; 
        String nonceB64;
        PublicKey chavePendente; //chave publica recebida
        String tokenPendente;
        final Set<String> topicos = ConcurrentHashMap.newKeySet();
    }

    private static final class TokenInfo {
        final long criadoMs;
        boolean usado = false;

        TokenInfo(long criadoMs) {
            this.criadoMs = criadoMs;
        }
    }

    private final Path replicasPath;
    private final Map<String, PublicKey> chavesRegistadas = new ConcurrentHashMap<>();
    private final Map<String, String> chavesB64 = new ConcurrentHashMap<>();
    private final Map<String, TokenInfo> tokens = new ConcurrentHashMap<>();
    private final Map<WebSocket, Sessao> sessoes = new ConcurrentHashMap<>();
    private final Map<String, Set<WebSocket>> subscricoes = new ConcurrentHashMap<>();

    private final BiConsumer<String, String> onMensagemLider; // (replicaIdAutenticado, payload)
    private final BiConsumer<String, String> onReplicaAutenticada; // (replicaId, evento)
    private final BiConsumer<String, String> eventLogger;
    private final SecureRandom rng = new SecureRandom();

    public PubSubHub(int porto, Path baseDir,
                     BiConsumer<String, String> onMensagemLider,
                     BiConsumer<String, String> onReplicaAutenticada,
                     BiConsumer<String, String> eventLogger) { //serve para enviar mensagens para as replicas e para as replicas se conectarem ao hub
        super(new InetSocketAddress(porto));
        setReuseAddr(true);
        this.replicasPath = baseDir.resolve("replicas.txt");
        this.onMensagemLider = onMensagemLider; //callback que entrega rapidamente as mensagens das replicas para o lider, ja que o hub pubsub corre no emsmo processo do lider, basta ele aceitar com .accept () a mensagem que vai para o seu topico
        this.onReplicaAutenticada = onReplicaAutenticada; //callback chamado quando uma replica ja esta autenticada pelo ED25519, sendo que serve para a replica se conectar ao hub e receber as mensagens do lider quevao para o tpico que ele subscreve 
        this.eventLogger = eventLogger; //log de eventos do lider, que aparecem tambem no discord
        carregarReplicas(); //arrancar a ligação ao hub de todas as replicas ao servidor
    }

    private synchronized void carregarReplicas() { //quando o web socket server inciia (processo do lider), vai recarregar todas as replicas que ja se encontram no ficheiro de replicas, alem das suas dhaves publicas
        if (!Files.exists(replicasPath)) return;
        try {
            for (String line : Files.readAllLines(replicasPath, StandardCharsets.UTF_8)) {
                if (line.isBlank()) continue;
                String[] parts = line.split(";", 2);
                if (parts.length == 2) {
                    String id = parts[0].trim();
                    String pkB64 = parts[1].trim();
                    PublicKey pk = parseEd25519PublicKey(pkB64);
                    chavesRegistadas.put(id, pk);
                    chavesB64.put(id, pkB64);
                }
            }
            System.out.println("Hub carregou " + chavesRegistadas.size() + " réplicas de replicas.txt.");
        } catch (Exception e) {
            System.err.println("Erro ao ler replicas.txt: " + e.getMessage());
        }
    }

    private synchronized void gravarReplicasAtomico() { //função para gravar as replicas no ficheiro de texto, com a chave publica em base 64
        try {
            // Serializa as chaves registadas num temporário antes da substituição atómica.
            StringBuilder sb = new StringBuilder();
            for (Map.Entry<String, String> e : chavesB64.entrySet()) {
                sb.append(e.getKey()).append(";").append(e.getValue()).append("\n");
            }
            Path tmp = replicasPath.resolveSibling("replicas.txt.tmp");
            Files.write(tmp, sb.toString().getBytes(StandardCharsets.UTF_8),
                    StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
            Files.move(tmp, replicasPath, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException e) {
            System.err.println("Erro ao gravar replicas.txt: " + e.getMessage());
        }
    }

    public String gerarToken() { //gerar token de 18 bytes, em base 64 url safe, quando uso o comando /replica-token no discord
        byte[] buf = new byte[18];
        rng.nextBytes(buf);
        String tok = Base64.getUrlEncoder().withoutPadding().encodeToString(buf);
        tokens.put(tok, new TokenInfo(System.currentTimeMillis()));
        return tok;
    }

    public synchronized boolean revogarReplica(String id) {//quando a replica é removida pelo lider, ou quando ela mesma decide se remover, ou por decisão do hub (nesta implementação apenas o lider pode revogar)
        PublicKey removida = chavesRegistadas.remove(id);//remove a cave publica
        chavesB64.remove(id);
        if (removida != null) {
            gravarReplicasAtomico(); //atualiza o ficheiro das replicas
        }
        // Desliga qualquer sessão ativa dessa réplica
        for (Map.Entry<WebSocket, Sessao> entry : sessoes.entrySet()) {
            if (id.equals(entry.getValue().replicaId)) {
                entry.getKey().close(1008, "Replica removida pelo administrador");
            }
        }
        //esta função faz a parte da revogação do websocket, ou seja, remover do ficheiro de replicas, chave publica  e fechar sessão, a parte de diminuir o numero de replicas registadas e a parte do espaço dos reservados é feita no replicaRegistry
        return removida != null;
    }

    public void publish(String topico, String mensagem) {
        // Encaminha somente para sessões que já subscreveram este tópico.
        //função usado somente pelo lider, ja que as replicas enviam mandndo com prefico "PUB" as mensagens, como o ACK, INVENTARIO E HB
        // publica mensagem do lider para as replicas individuais, ou das replicas para o lider se por exemplo mandarem o heartbeat ou o ack
        Set<WebSocket> subs = subscricoes.get(topico);
        if (subs == null) return;
        for (WebSocket ws : subs) {//abre um ciclo para enviar a mensagem para todas as replicas individuais que subscreveram aquele topico
            if (ws.isOpen()) { //verifica se as replicas tem ativa uma ligação websocket ao server websocket
                ws.send(mensagem);
            }
        }
    }

    @Override
    public void onStart() {
        System.out.println("PubSubHub WebSocket ativo no porto " + getPort());
    }

    @Override
    public void onOpen(WebSocket conn, ClientHandshake handshake) {// abre uma sessão para cada replica que se coneta
    // uma sessão individual de cada replica para o mesmo server do web socket
        sessoes.put(conn, new Sessao());
    }

    @Override
    public void onClose(WebSocket conn, int code, String reason, boolean remote) {
        Sessao s = sessoes.remove(conn);//remove a sessão individual websocket da replica que para de funcionar, removendo todas as subscrições a topicos que ela tem
        if (s != null) {
            for (String topico : s.topicos) {
                Set<WebSocket> set = subscricoes.get(topico);
                if (set != null) set.remove(conn);
            }
        }
    }

    @Override
    public void onError(WebSocket conn, Exception ex) {
        System.err.println("Erro WebSocket no Hub: " + ex.getMessage());
    }

    @Override
    public void onMessage(WebSocket conn, String message) {//tratar tipo de mensagem, se é nova é o ola, se é desafidada é o desaifio e prova, autenticada são as restantes
        Sessao s = sessoes.get(conn);
        if (s == null) {
            conn.close();
            return;
        }

        // A mensagem permitida depende da fase de autenticação desta ligação.
        try {
            if (s.estado == EstadoLigacao.NOVA) {
                processarOla(conn, s, message);
            } else if (s.estado == EstadoLigacao.DESAFIADA) {
                processarProva(conn, s, message);
            } else if (s.estado == EstadoLigacao.AUTENTICADA) {
                processarAutenticada(conn, s, message);
            }
        } catch (Exception e) {
            rejeitarEDesligar(conn, s, "Excecao no protocolo: " + e.getMessage());
        }
    }

    private void processarOla(WebSocket conn, Sessao s, String msg) throws Exception {
        String[] parts = msg.split(";", 4);
        if (!"OLA".equals(parts[0]) || parts.length < 2) {
            rejeitarEDesligar(conn, s, "Primeira mensagem invalida (esperado OLA)");
            return;
        }

        String id = parts[1].trim();
        if (id.isEmpty()) {
            rejeitarEDesligar(conn, s, "ID de replica vazio");
            return;
        }

        if (parts.length == 4) {
            // 1.º registo: OLA;<id>;<chavePublicaB64>;<token>
            String pkB64 = parts[2].trim();
            String token = parts[3].trim();

            if (chavesRegistadas.containsKey(id)) {
                // se a lista de chaves publicas do ficheiro de replicas, ja tiver essa, recusar
                rejeitarEDesligar(conn, s, "Replica ja registada; ligacoes seguintes devem usar OLA;<id>: " + id);
                return;
            }

            TokenInfo ti = tokens.get(token); //mesma coisa para o token
            if (ti == null || ti.usado || (System.currentTimeMillis() - ti.criadoMs) > Wire.TOKEN_VALIDADE_MS) {
                rejeitarEDesligar(conn, s, "Token invalido, expirado ou ja utilizado para " + id);
                return;
            }

            s.chavePendente = parseEd25519PublicKey(pkB64);//utiliza esta função do ED25519 para converter chave publica gerada quando a replic aarranca para objeto do tipo JAVA
            s.tokenPendente = token;
        } else if (parts.length == 2) {
            // Ligações seguintes: OLA;<id>
            PublicKey pk = chavesRegistadas.get(id);
            if (pk == null) {
                rejeitarEDesligar(conn, s, "Replica nao registada (falta token): " + id);
                return;
            }
            s.chavePendente = pk;
        } else {
            rejeitarEDesligar(conn, s, "Formato OLA invalido");
            return;
        }

        byte[] nonce = new byte[32];
        rng.nextBytes(nonce);
        s.replicaId = id;
        s.nonceB64 = Base64.getEncoder().encodeToString(nonce);
        s.estado = EstadoLigacao.DESAFIADA;

        conn.send("DESAFIO;" + s.nonceB64); //enviado o desafio para a replica
    }

    private void processarProva(WebSocket conn, Sessao s, String msg) throws Exception {
        String[] parts = msg.split(";", 3);
        // prova tem o PROVA, id Replica e Assinatura (assinatura = tpf-registo + replica id + noce juntamente com a chave priv)
        if (parts.length != 3 || !"PROVA".equals(parts[0])) {
            rejeitarEDesligar(conn, s, "Mensagem fora de ordem (esperado PROVA)");
            return;
        }

        String id = parts[1].trim();
        String sigB64 = parts[2].trim();

        if (!s.replicaId.equals(id)) {
            rejeitarEDesligar(conn, s, "ID na PROVA difere do OLA");
            return;
        }

        if (!verificarProva(id, s.nonceB64, sigB64, s.chavePendente)) { //vai verificar se a string de dados que eu montar é igual à assinatura descodificada sem estar em base 64
            rejeitarEDesligar(conn, s, "Assinatura Ed25519 invalida na PROVA de " + id);
            return;
        }

        // Consome o token e persiste a chave apenas após a PROVA válida
        if (s.tokenPendente != null) {
            synchronized (this) {//secção sicronizada para evitar que seja feita verificiação da prova a duas replicas ao mesmo tempo
                TokenInfo ti = tokens.get(s.tokenPendente);
                if (ti == null || ti.usado || (System.currentTimeMillis() - ti.criadoMs) > Wire.TOKEN_VALIDADE_MS) {
                    rejeitarEDesligar(conn, s, "Token expirou ou foi consumido concorrentemente");
                    return;
                }
                ti.usado = true; //ja nao pode ser usado denovo esse token
                String pkB64 = Base64.getEncoder().encodeToString(s.chavePendente.getEncoded());
                chavesRegistadas.put(id, s.chavePendente); //guarda a chave publica
                chavesB64.put(id, pkB64);//guarda a chave publica em base 64
                gravarReplicasAtomico(); //guarda o ficheiro com o id da replica e a chave publica em base 64
            }
        }

        s.nonceB64 = null; // Descarta o nonce após uso
        s.estado = EstadoLigacao.AUTENTICADA;
        onReplicaAutenticada.accept(id, "AUTENTICADA");//o lider recebe quando a replica é autenticada, para depois a registar no seu ficheiro e manter a ligação sem precisar mais do token
    }

    private void processarAutenticada(WebSocket conn, Sessao s, String msg) {//mensagens de sub mal exista o registo da replica para subcrever o seu topico individual + ctl
        if (msg.startsWith("SUB;")) { //se fpr mensagem de sub, é para replica subscrever o topico individual delas
            String topico = msg.substring(4).trim();
            String permitido = Wire.topicReplica(s.replicaId);//topico individual da replica
            if (!topico.equals(permitido) && !topico.equals(Wire.TOPICO_CTL)) { //ambos os dois topicos possiveis que a replica subscreve
                rejeitarEDesligar(conn, s, "Subscricao proibida de " + s.replicaId + " no topico " + topico);
                return;
            }
            s.topicos.add(topico);
            subscricoes.computeIfAbsent(topico, k -> ConcurrentHashMap.newKeySet()).add(conn); //se tiver permissao para subrecever o seu tpoico e o ctl, guarda essa sessao websocket no map de subscricoes
        } else if (msg.startsWith("PUB;")) { //mensagens das replicas para o lider (hb, inventario e ack)
            String[] parts = msg.split(";", 3);
            if (parts.length < 3) { //3 partes que sao o PUB, topico e payload
                rejeitarEDesligar(conn, s, "PUB mal formatado");
                return;
            }
            String topico = parts[1].trim();
            String payload = parts[2]; // payload depende da mensagem, se for inventário é -> INVENTARIO; Replica ID; Chunk1; Chun2 ...
            //Se for hb é -> HB; Replica ID; QUOTA; USADOS
            //Se for ack é -> ACK, Replica ID; Chunk ID; SHA256 Hash

            if (!Wire.TOPICO_LIDER.equals(topico)) { //verifica se o topico é mesmo tpf-lider
                rejeitarEDesligar(conn, s, "Publicacao proibida de " + s.replicaId + " no topico " + topico);
                return;
            }
            onMensagemLider.accept(s.replicaId, payload);// chega primeiro a este callback para entregar as manegsane diretamente ao leaderbot
        } else {
            rejeitarEDesligar(conn, s, "Comando invalido apos autenticacao: " + msg);
        }
    }

    public static boolean verificarProva(String id, String nonceB64, String sigB64, PublicKey pubKey) {//verificar se a assinatura da prova esta correta com base no id da replica, nonce e chave publica recebida no ola
        try {
            byte[] dados = ("tpf-registo|" + id + "|" + nonceB64).getBytes(StandardCharsets.UTF_8); // os dados que foram assinados pela replica vao para o topico tpf-registo
            // assina usando o tpf-registo para evitar que outras operações que usem o nonce sejam confundidas com a prova de autenticação, alem disso o id para provar ao lider que aquela chave publica que enviou no ola é da mesma replica
            byte[] sig = Base64.getDecoder().decode(sigB64);
            Signature verifier = Signature.getInstance("Ed25519");
            verifier.initVerify(pubKey);
            verifier.update(dados);
            return verifier.verify(sig);
        } catch (Exception e) {
            return false;
        }
    }

    private static PublicKey parseEd25519PublicKey(String pkB64) throws Exception { //utiliza o algoritmo ED25519 para converter a chave publica base 64 do ola para formato de chave publica java 
        byte[] bytes = Base64.getDecoder().decode(pkB64);
        KeyFactory kf = KeyFactory.getInstance("Ed25519");
        return kf.generatePublic(new X509EncodedKeySpec(bytes));
    }

    private void rejeitarEDesligar(WebSocket conn, Sessao s, String motivo) {
        String quem = (s != null && s.replicaId != null) ? s.replicaId : "desconhecido";
        System.err.println("[HUB ERRO] (" + quem + "): " + motivo);
        eventLogger.accept("ERRO", quem + " - " + motivo);//escreve no ficheiro de eventos do lider
        conn.close(1008, motivo);
    }
}