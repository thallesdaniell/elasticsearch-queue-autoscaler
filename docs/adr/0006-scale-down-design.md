# ADR 0006: desenho de scale down para Data Nodes

Status: aceita em 2026-12-16 para implementação. Pré-validação no lab concluída em 2026-12-20 (docs/scale-down-prevalidation.md); etapa 2 implementada. Evolui a ADR 0003, que permanece como registro da decisão de adiar a redução no MVP.

Contexto: o MVP só aumenta `count` e nunca reduz (ADR 0003). O custo do pico permanece até intervenção manual (docs/SPEC.md). Para reduzir Data Nodes com segurança é preciso drenar shards antes de remover o nó, respeitar ILM e manter o cluster em estado saudável durante toda a operação. Reduzir `count` sem evacuação pode perder réplicas ou disparar recovery em cascata.

Decisão: scale down entra como feature opt-in, por NodeSet, com um nó removido por operação, gates explícitos, histerese de 30 minutos e estados persistidos no `status`. A engine continua pura: recebe o estado observado e devolve uma decisão, sem efeitos colaterais. Os efeitos ficam no controller, que só escreve `count` por CAS, como hoje.

## Gates antes de iniciar a remoção

Todos precisam valer sobre o estado projetado após remover um nó, não sobre o estado atual.

1. Disco: uso projetado por nó abaixo de 70%.
2. Heap da JVM: uso projetado por nó abaixo de 75%.
3. CPU: média projetada por nó abaixo de 80% na janela de histerese.
4. Health do Elasticsearch `green`, sem relocação em andamento e sem recovery pendente.
5. Shards por nó projetados abaixo de `MaxShardsPerNode`.
6. Réplicas: os nós restantes comportam o número de réplicas configurado, respeitando allocation awareness quando configurado.
7. ILM: nenhum índice do tier afetado em fase que escreva ou mova dados durante a operação. Verificado via `_ilm/explain`.
8. Métrica ausente ou stale bloqueia. Nunca assumimos capacidade.

## Histerese

- Demanda abaixo do limiar por 30 minutos contínuos antes de qualquer remoção.
- Qualquer subida de demanda zera o timer.
- Após uma operação concluída ou abortada, cooldown próprio de scale down, separado do cooldown de scale up.
- Um decremento por ciclo.

## Escopo

Cada NodeSet tem sua própria política. Scale down é desligado por padrão e só vale para NodeSets que declararem explicitamente. Consistente com a ADR 0005, apenas uma operação ECK por vez no namespace.

## Estados persistidos em `status`

- `Draining`: `count` decrementado em uma unidade, por CAS. O ECK migra os shards do nó e só reduz o StatefulSet ao final. O operator observa o progresso (shards no nó, relocação, health) sem intervir na migração.
- `Removed`: ECK concluiu a migração, StatefulSet reduzido e health `green`. Operação encerrada.
- `Aborted`: demanda voltou a subir ou health degradou. O operator não força reversão de `count` enquanto o ECK estiver migrando. A política de abort depende do comportamento validado do ECK (ver abaixo) e registra o motivo.

A persistência no `status` permite que um restart do operator retome a operação do ponto em que parou, sem repetir nem pular etapas.

Mecanismo de drenagem: o ECK migra os shards ao reduzir `count` e só reduz o StatefulSet depois que a migração termina. Esse é o caminho suportado pelo ECK. O operator não chama a Shutdown API do Elasticsearch nem altera regras de alocação diretamente. Ele aplica os gates antes do decremento e observa o progresso.

Pré-validação obrigatória antes do aceite, no lab:
- Comportamento quando `count` é aumentado no meio de uma migração em andamento.
- Tempo de migração com shards grandes, para dimensionar `drainTimeoutSeconds`.
- Comportamento quando as réplicas exigem mais nós do que os restantes após o decremento (a documentação do ECK diz que nesse caso a migração não acontece).

## Falhas

- Relocação travada além do timeout efetivo: aborta e restaura `count`.
- Health cai para `yellow` ou `red` durante a evacuação: aborta.
- Demanda volta a subir durante a operação: aborta, porque remover nó em pico é o pior caso.
- Restart do operator: retoma pelo `status`.
- Conflito de `resourceVersion`: o CAS existente rejeita a escrita, e o reconcile seguinte reavalia.
- Cancelamento manual via modo `Audit` (ou `DryRun`, ou desabilitando a política): restaura `count` e não remove nada.
- `count` alterado por outro writer durante a drenagem: encerra como `Aborted/ExternalChange` sem escrever.

## Observabilidade

Métricas estáveis, sem rótulos de erro livre: operações iniciadas, concluídas e abortadas por motivo fixo, duração da evacuação, shards pendentes no nó em drenagem, projeção de disco, heap e CPU por gate.

## Testes obrigatórios antes do aceite

- Testes unitários da engine para cada gate, com fuzz sobre a projeção de capacidade.
- Injeção de falha com dados descartáveis no `hack/local/lab.py`: relocação travada, health degradando, restart do operator no meio da evacuação, demanda subindo durante a operação.
- Restauração validada de snapshot antes de qualquer teste destrutivo.
- Regressão: `FuzzNoScaleDown` e o teste `no scale down` são substituídos por testes do novo contrato, não apagados sem substituto.

## Consequências

- Scale down deixa de ser ausente e passa a ser opt-in e restrito a estados seguros.
- A API muda: `blockScaleDown` passa a ser parte de uma política explícita por NodeSet. Mudança de comportamento exige migração documentada.
- O operador continua sem gerenciar ILM, zonas, storage classes ou capacidade do node pool. Essas responsabilidades permanecem na infraestrutura, como já descrito em docs/SPEC.md.

## Alternativas descartadas

- Reduzir `count` direto sem evacuação: pode perder réplicas ou disparar recovery em cascata.
- Deletar Pods manualmente: contraria a regra de nunca substituir a reconciliação do ECK por operações diretas.
- Node Shutdown API chamada diretamente: a documentação do Elasticsearch diz que a API é voltada ao uso indireto por ECK, ECE e Elastic Service, e que o uso direto não é suportado. Descartada para não depender de um contrato não suportado.
- Scale down via HPA: o HPA não conhece o estado de shards nem a semântica de Data Nodes.

## Implementação em etapas

Etapa 1 (engine e API, sem mudança de comportamento):
- `spec.scaleDown` por NodeSet, com defaults da ADR e limites que só podem ficar mais estritos. `enabled=true` é recusado enquanto `safety.blockScaleDown=true`, e `blockScaleDown` continua aceitando apenas `true`. Logo, a política pode ser declarada, mas não ativada.
- `status.lowDemandSince` e `status.scaleDown` (`Draining`, `Removed`, `Aborted`) para retomar após restart.
- `engine.PlanScaleDown` aplica os gates sobre a projeção após remover o nó de maior ordinal (o que o ECK remove), com a carga dele dividida igualmente entre os restantes. Motivos são valores fixos.
- `engine.ProgressDrain` observa a drenagem e devolve `Removed` ou `Aborted` com motivo. Métrica ausente durante a drenagem não aborta; o `drainTimeoutSeconds` cobre esse caso.
- `FuzzNoScaleDown` foi substituído por `FuzzDesiredNeverShrinks` (o caminho de scale up continua sem reduzir) e `FuzzScaleDownContract` (no máximo um nó, nunca abaixo de `minReplicas`, nunca com gate falhando).

Etapa 2 (controller): coletar `_nodes/stats` (fs, jvm, os), réplicas, awareness e `_ilm/explain`; decrementar `count` por CAS; persistir o estado; métricas. Depende da pré-validação no lab.

Ponto resolvido pela pré-validação: não há exclusão de alocação. O ECK drena pela Node Shutdown API e, quando `count` volta ao valor anterior, cancela o shutdown sem recriar o Pod. Abortar é restaurar `count = fromReplicas` por CAS.

Etapa 2 (implementada):
- Opt-in duplo: `blockScaleDown` passa a aceitar `false`, mas só junto com `scaleDown.enabled=true`, e vice-versa (CEL e `engine.Validate`).
- Coleta em `safety.State`:
  - `_cluster/health` e `_cluster/settings` (awareness);
  - `_nodes/stats` com fs, jvm (pool old), os e `indices.store`;
  - `_cat/shards` (shards por nó, maior shard e réplicas efetivas dos índices do NodeSet, inclusive cópias não alocadas);
  - `_all/_ilm/explain`.

  Exige `view_index_metadata` na chave; sem ele, `MetricsMissing`.
- Ajustes da engine a partir do lab:
  - a projeção de disco usa o store do nó removido, não o filesystem (com `emptyDir`, o filesystem é do host), e soma o maior shard dele à divisão igual;
  - o heap usa o pool old, porque o heap total oscilou entre 34% e 83% em idle por garbage da young gen;
  - o timeout de drenagem é fixado no decremento como `max(drainTimeoutSeconds, store/drainBytesPerSecond)`.
- Controller:
  - grava `Draining` no status antes do decremento por CAS;
  - retoma a drenagem antes das verificações de convergência;
  - em abort, restaura `count`, exceto em `ExternalChange`;
  - métricas `eqa_scale_down_*`.
- Validado no lab com o operador em Auto:
  - remoção 3 → 2 em ~75 s, green o tempo todo;
  - abort por demanda no meio da drenagem, com carga (count restaurado no mesmo ciclo, shutdown cancelado, Pod mantido, 0 erros e 0 respostas 429);
  - gate de réplicas bloqueando com `percolates` em 2 réplicas;
  - 403 em `_ilm/explain` bloqueando com `MetricsMissing`;
  - Pod do operador apagado no meio da drenagem: o novo Pod retomou pelo `status` e concluiu `Removed`, sem segundo decremento.

Pendentes antes de produção: restauração de snapshot validada e medição de `drainBytesPerSecond` no ambiente real.
