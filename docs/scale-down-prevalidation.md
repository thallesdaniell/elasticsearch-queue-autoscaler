# Pré-validação de scale down no laboratório (ADR 0006)

Executado em 2026-12-20 no laboratório local (`docs/local-lab.md`): K3s v1.32.4, ECK 3.0.0, Elasticsearch 8.17.3, um master e três Data Nodes de 1 GiB (heap 384 MiB), `emptyDir`. O `count` do ECK foi alterado diretamente, com este operador em Audit. Os números de tempo e vazão são de laboratório e não valem como estimativa de produção; o comportamento do ECK e do Elasticsearch é o que importa aqui.

## Carga

Modelada a partir do contact-engine-indexer e do contact-engine-elastic-router:

- `contacts`: 6 primários, 1 réplica, 300 mil documentos (~610 MB primários). Bulk `update` com script Painless, `_id` por contato, `routing=tenant_id`, `retry_on_conflict=3`. Tenants em Zipf (s=1,1), o que deixa shards desiguais, como no cluster `default`.
- `percolates`: 3 primários, 1 réplica, 20 mil queries percolator filtradas por tenant, buscadas com `routing=tenant_id`.
- Durante os experimentos com carga: 2 writers (lotes de 200 updates) e 2 threads de percolate contínuas.

## Resultados

### 1. Tempo de drenagem (`drain-time`, com carga)

| Medida | Valor |
|---|---|
| 3 → 2 nós até green sem relocação | 67,5 s |
| Dados no nó removido no início | 9 shards, 1,18 GB |
| Vazão aparente | ~16,7 MiB/s |
| Erros e 429 na carga | 0 |
| p99 do bulk | ~100 ms → até 248 ms durante a relocação |
| p99 do percolate | ~15 ms, sem mudança |
| Documentos e health ao final | 300 mil, green |

O ECK drena pela Node Shutdown API (`type: REMOVE`): `IN_PROGRESS` → `COMPLETE` e só então remove o Pod. Confirma o mecanismo descrito na ADR 0006. O operador só precisa observar `_nodes/shutdown`, health e Pods.

O volume no nó removido cresceu de 436 MB para 1,18 GB em 30 s de carga, por causa dos segmentos gerados pelos updates. O `drainTimeoutSeconds` deve ser calculado sobre o tamanho medido no momento do decremento, não sobre um valor antigo.

### 2. Aumentar `count` no meio da drenagem (`scaleup-during-drain`, com carga)

- O ECK removeu o registro de shutdown em menos de 1 s depois de `count` voltar a 3.
- O Pod do nó em drenagem não foi recriado (mesmo UID).
- As relocações já iniciadas terminaram, e o cluster rebalanceou e ficou green em ~53 s.
- 0 erros, 0 respostas 429 e documentos preservados.

Consequência para a ADR: **não há exclusão de alocação a reverter**. Abortar é restaurar `count = fromReplicas` por CAS, e o ECK cancela o shutdown. Isso resolve o ponto em aberto registrado na ADR 0006.

### 3. Réplicas exigindo mais nós que os restantes (`replicas-block`)

`percolates` com 2 réplicas (3 cópias) em 3 nós, depois `count` 3 → 2:

- O ECK registrou o evento `Delayed: Requested topology change delayed by data migration` e, em seguida, **removeu o nó** quando o Elasticsearch marcou o shutdown como `COMPLETE`. O ES não considera bloqueante uma réplica que não cabe em nenhum outro nó.
- O cluster ficou **yellow** desde o início da drenagem e continuou yellow, com 3 réplicas de `percolates` sem alocação, durante os 2 minutos observados após a saída do nó.
- Não houve perda de dados (primário e uma réplica preservados), mas a redundância caiu.

Isso contradiz a expectativa da ADR, baseada na documentação do ECK, de que "a migração não acontece". **O ECK não protege contra esse caso.** O gate de réplicas do operador é obrigatório, não redundante. O `ProgressDrain` aborta ao ver health diferente de green, o que neste cenário teria disparado já no primeiro snapshot.

Na primeira execução, a observação parou quando o Pod sumiu, antes de o ES perceber a saída do nó, e registrou green. O experimento agora observa 2 minutos depois da remoção.

## Reprodução

Segunda execução completa no mesmo dia, em laboratório recriado do zero (`down`, `up`), depois do cenário original `test`, que passou:

| Experimento | 1ª execução | 2ª execução |
|---|---|---|
| `drain-time` | 67,5 s; 1,18 GB; ~16,7 MiB/s; p99 bulk até 248 ms | 68,8 s; 0,93 GB; ~12,9 MiB/s; p99 bulk até 368 ms |
| `scaleup-during-drain` | Shutdown cancelado; Pod mantido; green | Igual |
| `replicas-block` | Nó removido; yellow; 3 réplicas sem alocação | Igual |

Em todas as execuções: 0 erros, 0 respostas 429, 300 mil documentos preservados e green após restaurar 3 nós.

## Implicações para a etapa 2

1. Abort = restaurar `count` por CAS. Validado.
2. Gate de réplicas antes do decremento: obrigatório. Considerar todos os índices do NodeSet, incluindo `percolates`, cuja regra de réplicas é por nós.
3. Abortar ao ver health não green durante a drenagem: necessário. Na drenagem normal a health ficou green o tempo todo, então não houve falso positivo.
4. `drainTimeoutSeconds`: calcular a partir dos bytes no nó no momento do decremento e de uma vazão conservadora medida no ambiente real. O valor do laboratório não serve.
5. A projeção da etapa 1 divide a carga igualmente. Com routing por tenant, os shards variam muito (de 17 mil a 62 mil documentos por shard primário de `contacts` no seed). Considerar o maior shard do nó removido.

## Reproduzir

```bash
make local-up
python3 hack/local/lab.py workload
python3 hack/local/lab.py seed --docs 300000
python3 hack/local/lab.py experiment drain-time --load
python3 hack/local/lab.py experiment scaleup-during-drain --load
python3 hack/local/lab.py experiment replicas-block
make local-down
```
