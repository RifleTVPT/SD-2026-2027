package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;

/**
 * Catálogo persistente do Líder (catalogo.txt).
 * Formato por linha: chunkId;lsnDe;lsnAte;tamanho;replicas;estado
 *
 * PAPEL NO SISTEMA:
 * - Mantém o mapeamento autoritativo de cada chunkId para o intervalo de LSN [lsnDe..lsnAte],
 *   tamanho, réplicas confirmadas e estado (SELADO / DURAVEL).
 * - No Sprint E2-04, suporta também o Reconciler (adicionar/remover cópias e filtrar cópias não mortas),
 *   a Recuperação parcial (chunksEntre) e a replicação cifrada em Manifesto (paraManifesto/deManifesto).
 *
 * MODELO DE THREADS E CONCORRÊNCIA:
 * - Acedido pelas threads do JDA (/estado, /recuperar), callbacks WebSocket (ACK/INVENTARIO),
 *   selagem de chunks e pelo Reconciler periódico. Todos os métodos de leitura/escrita são 'synchronized(this)'
 *   e todas as alterações reescrevem 'catalogo.txt' atomicamente via ATOMIC_MOVE.
 */
public final class Catalog {

    public enum EstadoChunk {
        SELADO, DURAVEL
    }

    public static final class EntradaCatalogo {
        public final String chunkId;
        public final long lsnDe;
        public final long lsnAte;
        public final long tamanho;
        public final Set<String> replicas = new LinkedHashSet<>();
        public EstadoChunk estado;

        public EntradaCatalogo(String chunkId, long lsnDe, long lsnAte, long tamanho, EstadoChunk estado) {
            this.chunkId = chunkId;
            this.lsnDe = lsnDe;
            this.lsnAte = lsnAte;
            this.tamanho = tamanho;
            this.estado = estado;
        }

        public String toLine() {
            String reps = String.join(",", replicas);
            return chunkId + ";" + lsnDe + ";" + lsnAte + ";" + tamanho + ";" + reps + ";" + estado.name();
        }
    }

    private final Path catalogPath;
    private final Map<String, EntradaCatalogo> entradas = new LinkedHashMap<>();

    public Catalog(Path baseDir) {
        this.catalogPath = baseDir.resolve("catalogo.txt");
        carregar();
    }

    private synchronized void carregar() {//função que serve para quando o lider é reniciado, carregar novamente o seu ficheiro de catalogo
        if (!Files.exists(catalogPath)) return;
        try {
            // Reconstrói as entradas em memória a partir do formato delimitado por ';'.
            List<String> lines = Files.readAllLines(catalogPath, StandardCharsets.UTF_8);
            for (String line : lines) {
                if (line.isBlank()) continue;
                String[] parts = line.split(";", 6);
                if (parts.length == 6) {
                    String id = parts[0];
                    long lsnDe = Long.parseLong(parts[1]);
                    long lsnAte = Long.parseLong(parts[2]);
                    long tamanho = Long.parseLong(parts[3]);
                    EstadoChunk est = EstadoChunk.valueOf(parts[5]);
                    EntradaCatalogo e = new EntradaCatalogo(id, lsnDe, lsnAte, tamanho, est);
                    if (!parts[4].isBlank()) {
                        for (String r : parts[4].split(",")) {
                            if (!r.isBlank()) e.replicas.add(r.trim());
                        }
                    }
                    entradas.put(id, e);
                }
            }
            System.out.println("Catálogo carregado com " + entradas.size() + " entradas.");
        } catch (Exception e) {
            System.err.println("Erro ao carregar catalogo.txt: " + e.getMessage());
        }
    }

    public synchronized void adicionar(String chunkId, long lsnDe, long lsnAte, long tamanho) { //serve para gravar mal é selado o chunk
        // Um chunk novo começa sem confirmações e é persistido imediatamente.
        // um chunk mal chegue, vem logo como selado, com os ids das replicas vazio
        EntradaCatalogo e = new EntradaCatalogo(chunkId, lsnDe, lsnAte, tamanho, EstadoChunk.SELADO);
        entradas.put(chunkId, e);
        gravarAtomico();
    }

    /**
     * Regista a confirmação (ACK) de uma réplica para um chunk.
     * Devolve true se esta confirmação fez o chunk transitar para DURAVEL agora.
     */
    public synchronized boolean confirmar(String chunkId, String replicaId) {
        EntradaCatalogo e = entradas.get(chunkId);
        if (e == null) return false; //verifica se ja existe esse chunk id rregistado como selado

        // Set evita contar duas vezes um ACK repetido da mesma réplica.
        boolean mudou = e.replicas.add(replicaId);
        boolean tornouDuravel = false;

        int quorum = Wire.quorumDuravel(Wire.R_ATUAL);//se atingiu a maioria, se era selado antes, entao passa a durabel
        if (e.estado == EstadoChunk.SELADO && e.replicas.size() >= quorum) {
            e.estado = EstadoChunk.DURAVEL;
            tornouDuravel = true;
            mudou = true;
        }

        if (mudou) {
            gravarAtomico();//gravar novamente no ficheiro do catalogo, agora associando as replicas e mudando para duravel
        }
        return tornouDuravel;
    }

    public synchronized Set<String> copias(String chunkId) { //devolve o numero de copias que ha de um cunk
        EntradaCatalogo e = entradas.get(chunkId);
        return e == null ? Collections.emptySet() : new LinkedHashSet<>(e.replicas);
    }

    public synchronized EntradaCatalogo get(String chunkId) { //obtem o chunk id de uma entrada do catalogo
        return entradas.get(chunkId);
    }

    public synchronized Collection<EntradaCatalogo> todas() { //obtem a totalidade das entradas
        return new ArrayList<>(entradas.values());
    }

    public synchronized void gravarAtomico() {
        try {
            // O catálogo novo é preparado ao lado do destino e só depois substitui o ficheiro atual.
            StringBuilder sb = new StringBuilder();
            for (EntradaCatalogo e : entradas.values()) {
                sb.append(e.toLine()).append("\n");
            }
            Path tmp = catalogPath.resolveSibling("catalogo.txt.tmp");//grava primeiro no ficheiro tmp, caso falhe nao perde o catalogo original anterior
            Files.write(tmp, sb.toString().getBytes(StandardCharsets.UTF_8),
                    StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
            Files.move(tmp, catalogPath, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException e) {
            System.err.println("Erro ao gravar catalogo.txt atomicamente: " + e.getMessage());
        }
    }

    /**
     * Acrescenta uma réplica ao conjunto de cópias do chunk (usado no regresso/INVENTARIO)
     * e persiste o catálogo atomicamente se houve alteração.
     */
    public synchronized void adicionarReplica(String chunkId, String replica) {
        EntradaCatalogo e = entradas.get(chunkId);
        if (e == null) return;
        if (e.replicas.add(replica)) gravarAtomico();
    }

    /**
     * Remove uma réplica do conjunto de cópias do chunk (usado em EXCESSO/DELETE e POSSE_FALHOU)
     * e persiste o catálogo atomicamente se houve alteração.
     */
    public synchronized void removerReplica(String chunkId, String replica) {
        EntradaCatalogo e = entradas.get(chunkId);
        if (e == null) return;
        if (e.replicas.remove(replica)) gravarAtomico();
    }

    /**
     * Devolve os chunks ordenados por LSN que intersetam o intervalo [lsnDe, lsnAte].
     * Onde é utilizado: Recovery.recuperar() no comando `/recuperar`.
     */
    public synchronized Collection<EntradaCatalogo> chunksEntre(long lsnDe, long lsnAte) {
        List<EntradaCatalogo> resultado = new ArrayList<>();
        for (EntradaCatalogo e : entradas.values()) {
            if (e.lsnDe <= lsnAte && e.lsnAte >= lsnDe) resultado.add(e);
        }
        resultado.sort(Comparator.comparingLong(a -> a.lsnDe));
        return resultado;
    }

    /**
     * Devolve as réplicas detentoras do chunk que não estão MORTA (VIVA e SUSPEITA),
     * evitando reparações desnecessárias em reinícios curtos (exceto se FALHA4_SO_VIVA estiver ativa).
     * Onde é utilizado: Reconciler.repararSubreplicados(), removerExcesso() e LeaderBot (/estado).
     */
    public synchronized Set<String> copiasNaoMortas(String chunkId, ReplicaRegistry registry) {
        Set<String> validas = new LinkedHashSet<>();
        EntradaCatalogo e = entradas.get(chunkId);
        if (e == null) return validas;
        for (String replica : e.replicas) {
            HeartbeatMonitor.Estado estado = registry.estado(replica);
            if (Wire.FALHA4_SO_VIVA) {
                if (estado == HeartbeatMonitor.Estado.VIVA) validas.add(replica);
            } else if (estado != HeartbeatMonitor.Estado.MORTA) {
                validas.add(replica);
            }
        }
        return validas;
    }

    /**
     * Serializa o catálogo completo para UTF-8 antes de ser cifrado em manifesto pelo Reconciler.
     */
    public synchronized byte[] paraManifesto() {
        StringBuilder sb = new StringBuilder();
        for (EntradaCatalogo e : entradas.values()) sb.append(e.toLine()).append('\n');
        return sb.toString().getBytes(StandardCharsets.UTF_8);
    }

    /**
     * Reconstrói o catálogo em memória a partir dos bytes decifrados de um manifesto autenticado.
     * Onde é utilizado: Recovery.executarRecuperarTudo().
     */
    public synchronized void deManifesto(byte[] dados) {
        entradas.clear();
        String texto = new String(dados, StandardCharsets.UTF_8);
        for (String line : texto.split("\\R")) {
            if (line.isBlank()) continue;
            String[] p = line.split(";", 6);
            if (p.length != 6) continue;
            try {
                EntradaCatalogo e = new EntradaCatalogo(p[0], Long.parseLong(p[1]), Long.parseLong(p[2]),
                        Long.parseLong(p[3]), EstadoChunk.valueOf(p[5]));
                if (!p[4].isBlank()) for (String r : p[4].split(",")) e.replicas.add(r);
                entradas.put(p[0], e);
            } catch (RuntimeException ignored) {}
        }
    }
}