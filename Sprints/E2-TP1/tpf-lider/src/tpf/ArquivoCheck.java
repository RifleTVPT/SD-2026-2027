package tpf;

import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.stream.Stream;

/**
 * Ferramenta Offline de Auditoria e Análise Pós-Ensaio (Sprint E2-04).
 *
 * PAPEL NO SISTEMA:
 * Lê apenas os ficheiros persistidos em disco pelo líder e pelas réplicas (sem rede nem processos ativos)
 * e gera um relatório completo em 6 secções para validar os critérios de aceitação:
 * 1. DURABILIDADE: Identifica LSNs em falta no 'registos.log' final (nunca selados, selados sem DURAVEL, ou perdidos).
 * 2. REPLICACAO FINAL: Compara os ficheiros '.bin' reais nas pastas das réplicas com 'catalogo.txt' (<R, =R, >R).
 * 3. OCUPACAO POR REPLICA: Calcula bytes usados, percentagem da quota e desvio-padrão em pontos percentuais.
 * 4. REPARACOES: Cruzando 'falhas.txt' com 'eventos-lider.txt', mede os tempos até MORTA, 1.ª REPARACAO e último ACK.
 * 5. ZERO-KNOWLEDGE: Confirma que nenhum ficheiro das réplicas contém texto claro (> 8 chars) de 'registos.log'.
 * 6. INTEGRIDADE: Contabiliza eventos INTEGRIDADE e POSSE_FALHOU por réplica.
 *
 * MODELO DE THREADS:
 * Execução sequencial em linha de comandos na Thread Main.
 *
 * COMO EXECUTAR:
 * java -cp out tpf.ArquivoCheck <pastaLider> <pastaReplica>... [falhas.txt] [registos-ref.log]
 */
public final class ArquivoCheck {

    public static void main(String[] args) throws Exception {
        if (args.length < 2) {
            System.err.println("Uso: ArquivoCheck <pastaLider> <pastaReplica>... [falhas.txt] [registos-ref.log]");
            return;
        }

        Path pastaLider = Paths.get(args[0]);
        List<Path> pastasReplicas = new ArrayList<>();
        Path falhasPath = null;
        Path refLogPath = null;

        for (int i = 1; i < args.length; i++) {
            Path p = Paths.get(args[i]);
            if (Files.isDirectory(p)) {
                pastasReplicas.add(p);
            } else if (Files.isRegularFile(p)) {
                String fn = p.getFileName().toString();
                if (fn.endsWith(".log")) refLogPath = p;
                else falhasPath = p;
            }
        }

        System.out.println("==========================================================");
        System.out.println("              RELATORIO DE AUDITORIA ArquivoCheck         ");
        System.out.println("==========================================================\n");

        List<String> eventosLider = lerLinhas(pastaLider.resolve("eventos-lider.txt"));
        List<String> linhasCatalogo = lerLinhas(pastaLider.resolve("catalogo.txt"));
        List<String> linhasLog = lerLinhas(pastaLider.resolve("registos.log"));

        System.out.println("1. DURABILIDADE");
        Set<Long> lsnNoLog = new TreeSet<>();
        long maxLsnLog = 0;
        for (String l : linhasLog) {
            String[] p = l.split(";", 2);
            if (p.length >= 1 && !p[0].isBlank()) {
                try {
                    long lsn = Long.parseLong(p[0].trim());
                    lsnNoLog.add(lsn);
                    maxLsnLog = Math.max(maxLsnLog, lsn);
                } catch (NumberFormatException ignored) {}
            }
        }

        Set<Long> lsnReferencia = new TreeSet<>();
        if (refLogPath != null) {
            for (String l : lerLinhas(refLogPath)) {
                String[] p = l.split(";", 2);
                if (p.length >= 1 && !p[0].isBlank()) {
                    try { lsnReferencia.add(Long.parseLong(p[0].trim())); } catch (NumberFormatException ignored) {}
                }
            }
        } else {
            for (String ev : eventosLider) {
                String[] p = ev.split(";", 3);
                if (p.length == 3 && "REGISTO".equals(p[1])) {
                    for (String kv : p[2].split(",")) {
                        if (kv.startsWith("lsn=")) {
                            try { lsnReferencia.add(Long.parseLong(kv.substring(4).trim())); } catch (Exception ignored) {}
                        }
                    }
                }
            }
        }

        Set<Long> lsnSelados = new TreeSet<>();
        Set<String> chunksDuraveis = new HashSet<>();
        Map<String, long[]> intervaloChunk = new HashMap<>();
        for (String ev : eventosLider) {
            String[] p = ev.split(";", 3);
            if (p.length < 3) continue;
            if ("SELADO".equals(p[1])) {
                String cid = null;
                long de = -1, ate = -1;
                for (String kv : p[2].split(",")) {
                    if (kv.startsWith("chunkId=")) cid = kv.substring(8).trim();
                    else if (kv.startsWith("lsnDe=")) de = Long.parseLong(kv.substring(6).trim());
                    else if (kv.startsWith("lsnAte=")) ate = Long.parseLong(kv.substring(7).trim());
                }
                if (cid != null && de >= 0 && ate >= de) {
                    intervaloChunk.put(cid, new long[]{de, ate});
                    for (long x = de; x <= ate; x++) lsnSelados.add(x);
                }
            } else if ("DURAVEL".equals(p[1])) {
                chunksDuraveis.add(p[2].trim());
            }
        }

        Set<Long> lsnDuraveis = new TreeSet<>();
        for (String cid : chunksDuraveis) {
            long[] iv = intervaloChunk.get(cid);
            if (iv != null) for (long x = iv[0]; x <= iv[1]; x++) lsnDuraveis.add(x);
        }

        long maxLsnTotal = Math.max(maxLsnLog, lsnReferencia.isEmpty() ? 0 : Collections.max(lsnReferencia));
        maxLsnTotal = Math.max(maxLsnTotal, lsnSelados.isEmpty() ? 0 : Collections.max(lsnSelados));
        List<Long> nuncaSelados = new ArrayList<>();
        List<Long> seladosSemDuravel = new ArrayList<>();
        List<Long> duraveisPerdidos = new ArrayList<>();
        for (long x = 1; x <= maxLsnTotal; x++) {
            if (!lsnNoLog.contains(x)) {
                if (!lsnSelados.contains(x)) nuncaSelados.add(x);
                else if (!lsnDuraveis.contains(x)) seladosSemDuravel.add(x);
                else duraveisPerdidos.add(x);
            }
        }
        System.out.println("   - Registos presentes no registos.log final: " + lsnNoLog.size());
        System.out.println("   - LSN em falta (nunca selados): " + nuncaSelados.size() + " -> " + nuncaSelados);
        System.out.println("   - LSN em falta (selados sem DURAVEL): " + seladosSemDuravel.size() + " -> " + seladosSemDuravel);
        System.out.println("   - LSN duraveis perdidos: " + duraveisPerdidos.size() + " -> " + duraveisPerdidos + "\n");

        System.out.println("2. REPLICACAO FINAL (R=" + Wire.R_ATUAL + ")");
        Map<String, Set<String>> chunksReais = new TreeMap<>();
        Map<String, Long> bytesPorReplica = new LinkedHashMap<>();
        for (Path repDir : pastasReplicas) {
            String repId = repDir.getFileName().toString().replace("dados-", "");
            long usados = 0;
            try (Stream<Path> s = Files.list(repDir)) {
                for (Path f : s.toList()) {
                    String fn = f.getFileName().toString();
                    if (fn.endsWith(".bin") && !fn.equals("manifesto.bin")) {
                        String cid = fn.substring(0, fn.length() - 4);
                        chunksReais.computeIfAbsent(cid, k -> new TreeSet<>()).add(repId);
                        usados += Files.size(f);
                    }
                }
            }
            bytesPorReplica.put(repId, usados);
        }

        Set<String> todos = new TreeSet<>(chunksReais.keySet());
        Map<String, Set<String>> chunksCatalogo = new TreeMap<>();
        for (String line : linhasCatalogo) {
            String[] p = line.split(";", 6);
            if (p.length < 6) continue;
            todos.add(p[0].trim());
            Set<String> reps = new TreeSet<>();
            if (!p[4].isBlank()) Collections.addAll(reps, p[4].split(","));
            chunksCatalogo.put(p[0].trim(), reps);
        }
        int menosR = 0, igualR = 0, maisR = 0, divergencias = 0;
        for (String cid : todos) {
            Set<String> reais = chunksReais.getOrDefault(cid, Collections.emptySet());
            Set<String> cat = chunksCatalogo.getOrDefault(cid, Collections.emptySet());
            if (reais.size() < Wire.R_ATUAL) menosR++;
            else if (reais.size() == Wire.R_ATUAL) igualR++;
            else maisR++;
            if (!cat.equals(reais)) {
                divergencias++;
                System.out.println("   [DIVERGENCIA] " + cid + " catalogo=" + cat + " disco=" + reais);
            }
        }
        System.out.println("   - Total: " + todos.size() + " | Divergencias: " + divergencias);
        System.out.println("   - <R=" + menosR + " |=R=" + igualR + " |>R=" + maisR + "\n");

        System.out.println("3. OCUPACAO POR REPLICA");
        Map<String, Long> quotas = carregarQuotas(pastaLider, pastasReplicas);
        List<Double> percentagens = new ArrayList<>();
        for (Map.Entry<String, Long> e : bytesPorReplica.entrySet()) {
            long quota = quotas.getOrDefault(e.getKey(), 0L);
            double pct = quota > 0 ? e.getValue() * 100.0 / quota : 0;
            percentagens.add(pct);
            String alerta = quota > 0 && e.getValue() > quota ? " [EXCESSO DE QUOTA]" : "";
            System.out.printf("   - %s: %d/%d B (%.2f%%)%s%n", e.getKey(), e.getValue(), quota, pct, alerta);
        }
        double media = percentagens.stream().mapToDouble(Double::doubleValue).average().orElse(0);
        double variancia = percentagens.stream().mapToDouble(v -> Math.pow(v - media, 2)).average().orElse(0);
        System.out.printf("   - Desvio-padrao: %.2f pp%n%n", Math.sqrt(variancia));

        System.out.println("4. REPARACOES");
        if (falhasPath != null) {
            for (String fl : lerLinhas(falhasPath)) {
                String[] fp = fl.split(";", 2);
                if (fp.length < 2) continue;
                String rep = fp[0].trim();
                long tFalha = Long.parseLong(fp[1].trim());
                long tMorta = 0, tPrimRep = 0, tUltAck = 0;
                Set<String> reparados = new HashSet<>();
                for (String ev : eventosLider) {
                    String[] ep = ev.split(";", 3);
                    if (ep.length < 3) continue;
                    long ts = Long.parseLong(ep[0]);
                    if (ts < tFalha) continue;
                    if ("ESTADO".equals(ep[1]) && ep[2].startsWith(rep + " ") && ep[2].contains("MORTA")) {
                        if (tMorta == 0) tMorta = ts;
                    }
                    if ("REPARACAO".equals(ep[1])) {
                        if (tPrimRep == 0) tPrimRep = ts;
                        reparados.add(ep[2].split(";", 3)[0]);
                    }
                    if ("ACK".equals(ep[1])) {
                        String cid = ep[2].split(" ", 2)[0];
                        if (reparados.contains(cid) && ts > tUltAck) tUltAck = ts;
                    }
                }
                System.out.printf("   - %s MORTA=%d REPARACAO=%d ULTIMO_ACK=%d CHUNKS=%d%n",
                        rep, tMorta > 0 ? tMorta - tFalha : -1,
                        tPrimRep > 0 ? tPrimRep - tFalha : -1,
                        tUltAck > 0 ? tUltAck - tFalha : -1, reparados.size());
            }
        } else {
            System.out.println("   - falhas.txt nao fornecido");
        }
        System.out.println();

        System.out.println("5. ZERO-KNOWLEDGE");
        Set<String> textosClaros = new HashSet<>();
        for (String l : linhasLog) {
            String[] p = l.split(";", 5);
            if (p.length == 5) {
                try {
                    String claro = new String(Base64.getDecoder().decode(p[4]), StandardCharsets.UTF_8);
                    if (claro.length() > 8) textosClaros.add(claro);
                } catch (Exception ignored) {}
            }
        }
        int fugas = 0;
        for (Path repDir : pastasReplicas) {
            try (Stream<Path> s = Files.list(repDir)) {
                for (Path f : s.toList()) {
                    if (!Files.isRegularFile(f)) continue;
                    String conteudo = new String(Files.readAllBytes(f), StandardCharsets.ISO_8859_1);
                    for (String segredo : textosClaros) if (conteudo.contains(segredo)) fugas++;
                }
            }
        }
        System.out.println("   - Ocorrencias de texto claro >8 chars: " + fugas + "\n");

        System.out.println("6. INTEGRIDADE");
        Map<String, Integer> integridade = new TreeMap<>();
        Map<String, Integer> posse = new TreeMap<>();
        for (String ev : eventosLider) {
            String[] ep = ev.split(";", 3);
            if (ep.length < 3) continue;
            if ("INTEGRIDADE".equals(ep[1])) {
                String[] d = ep[2].split(";");
                if (d.length >= 2) integridade.merge(d[1].trim(), 1, Integer::sum);
            } else if ("POSSE_FALHOU".equals(ep[1])) {
                String[] d = ep[2].split(";");
                if (d.length >= 2) posse.merge(d[1].trim(), 1, Integer::sum);
            }
        }
        System.out.println("   - INTEGRIDADE por replica: " + integridade);
        System.out.println("   - POSSE_FALHOU por replica: " + posse);
    }

    private static Map<String, Long> carregarQuotas(Path pastaLider, List<Path> pastasReplicas) {
        Map<String, Long> quotas = new HashMap<>();
        for (String l : lerLinhas(pastaLider.resolve("replicas.txt"))) {
            String[] p = l.split(";", 3);
            if (p.length == 3) {
                try { quotas.put(p[0].trim(), Long.parseLong(p[2].trim())); } catch (NumberFormatException ignored) {}
            }
        }
        Map<String, Long> defaults = Map.of(
                "A", 8L * 1024 * 1024, "B", 2L * 1024 * 1024,
                "C", 4L * 1024 * 1024, "D", 6L * 1024 * 1024,
                "E", 10L * 1024 * 1024);
        for (Path dir : pastasReplicas) {
            String id = dir.getFileName().toString().replace("dados-", "");
            quotas.putIfAbsent(id, defaults.getOrDefault(id, 0L));
        }
        return quotas;
    }

    private static List<String> lerLinhas(Path p) {
        if (!Files.exists(p)) return Collections.emptyList();
        try { return Files.readAllLines(p, StandardCharsets.UTF_8).stream().filter(l -> !l.isBlank()).toList(); }
        catch (Exception e) { return Collections.emptyList(); }
    }
}
