package tpf;

import java.util.*;

/**
 * Programa autónomo para executar a experiência estatística do Placement.
 * Chama Placement.choose repetidamente sem reservas e escreve as contagens no
 * stdout; não inicia líder, réplica nem threads de serviço.
 * Alfa = 0.0, 1.0 e 2.0 são testados com o mesmo conjunto de capacidades e chunkIds.
 * Alfa = 0.0 deve distribuir uniformemente; alfa > 1.0 deve favorecer as réplicas com mais espaço livre.; alfa = 2.0 deve favorecer ainda mais as réplicas com mais espaço livre.
 * por exemplo, neste caso, com alfa = 0.0 e fator 1, seria aproximadamente 25% dos chunks para cada replica (2500), com 1.0 seria 40% para A, 10 para B, 20 para C e 30 para D, com 2.0 seris 53 para A, 4 para B, 13 para C e 30 para D
 */
public class PlacementExperiment {

    public static void main(String[] args) {
        int totalChunks = 10_000;
        long tamanhoChunk = 4096L;
        long mb = 1024L * 1024L;//transforma bytes em mb

        List<Placement.Candidate> replicas = List.of(
                new Placement.Candidate("A (8 MB)", 8 * mb),
                new Placement.Candidate("B (2 MB)", 2 * mb),
                new Placement.Candidate("C (4 MB)", 4 * mb),
                new Placement.Candidate("D (6 MB)", 6 * mb)
        );

        for (double alfa : new double[]{0.0, 1.0, 2.0}) {
            // Cada valor de alfa usa o mesmo conjunto de capacidades e chunkIds.
            Placement p = new Placement(alfa, Wire.MARGEM_BYTES);
            Map<String, Integer> contagem = new LinkedHashMap<>();
            for (Placement.Candidate c : replicas) contagem.put(c.id, 0);

            for (int i = 0; i < totalChunks; i++) {
                String chunkId = String.format("%064x", i + 1);
                List<String> escolhidas = p.choose(chunkId, tamanhoChunk, 1, replicas, Collections.emptySet());
                if (!escolhidas.isEmpty()) {
                    contagem.merge(escolhidas.get(0), 1, Integer::sum);
                }
            }

            System.out.println("=== Experiência 5: alfa = " + alfa + " (10 000 chunks) ===");
            for (Map.Entry<String, Integer> e : contagem.entrySet()) {
                double pct = (e.getValue() * 100.0) / totalChunks;
                System.out.printf("  %-10s -> %5d chunks (%.2f%%)%n", e.getKey(), e.getValue(), pct);
            }
            System.out.println();
        }
    }
}