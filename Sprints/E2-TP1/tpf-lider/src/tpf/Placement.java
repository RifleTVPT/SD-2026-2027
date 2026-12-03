package tpf;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Set;

/**
 * Escolhe réplicas elegíveis para um chunk através de rendezvous hashing ponderado.
 * Chamado por ReplicaRegistry.reserveAndChoose e diretamente por PlacementExperiment.
 * Não mantém estado entre chamadas.
 */
public final class Placement {

    // Vista de uma réplica no instante da decisão
    public static final class Candidate {
        public final String id;
        public final long free; // quota - usados - reservados, em bytes

        public Candidate(String id, long free) {
            this.id = id;
            this.free = free;
        }
    }

    private final double alpha;
    private final long margin;

    public Placement(double alpha, long margin) {
        this.alpha = alpha;
        this.margin = margin;
    }

    // u(c, r) uniforme em ]0, 1[, a partir dos primeiros 53 bits de SHA-256(c | r)
    // esse u é um  valor aleatório uniformemente distribuído no intervalo ]0, 1[
    // usado no calculo do score, usando o algoritmo do rendezvous hashing
    static double unit(String chunkId, String replicaId) {
        try {
            // Os primeiros 53 bits são convertidos para um valor estritamente entre 0 e 1.
            byte[] h = MessageDigest.getInstance("SHA-256")
                    .digest((chunkId + "|" + replicaId).getBytes(StandardCharsets.UTF_8));
            long v = 0;
            for (int i = 0; i < 8; i++) v = (v << 8) | (h[i] & 0xff);
            v >>>= 11;
            return (v + 0.5) / (double) (1L << 53);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    double score(String chunkId, Candidate c) {
        return Math.pow((double) c.free, alpha) / -Math.log(unit(chunkId, c.id));
        // espaço livre do candidato elevado a alpha, dividido por o logaritmo negativo do pseudo-aleatorio numero de 0 a 1
    }

    // Devolve até 'count' réplicas, por ordem decrescente de pontuação; pode devolver menos
    // size é o tamanho do chunk, count é o numero total de replicas (fator de replicação), o alive sao as replicas que nao estao mortas, os exlude sao replicas excluidas, tanto as que estão mortas, como as que ja foram usadas em rondas anteriores
    public List<String> choose(String chunkId, long size, int count,
                               Collection<Candidate> alive, Set<String> exclude) {
        List<Candidate> ok = new ArrayList<>();
        // Elimina IDs excluídos e candidatos sem espaço para chunk e margem.
        for (Candidate c : alive) {
            if (!exclude.contains(c.id) && c.free >= size + margin) {
                ok.add(c);
            }
        }
        // Ordena pela pontuação e devolve no máximo count IDs distintos.
        ok.sort(Comparator.comparingDouble((Candidate c) -> score(chunkId, c)).reversed());
        List<String> out = new ArrayList<>();
        for (int i = 0; i < Math.min(count, ok.size()); i++) { //math min porque pode haver menos replicas disponiveis do que as necessárias para o fator de replicação
            out.add(ok.get(i).id);
        }
        return out;
    }
}