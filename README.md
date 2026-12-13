# merotec-autoflow

`merotec-autoflow` é uma biblioteca Python pequena para criar fluxos de automação
observáveis, testáveis e fáceis de compor.

A ideia inicial é simples: cada etapa recebe um dicionário de contexto, devolve
novos valores e o fluxo registra eventos de execução. Isso serve para scripts,
rotinas de ETL leves, automações internas, bots locais e protótipos que precisam
crescer sem virar um bloco único de código.

## Instalação

O pacote já está disponível no PyPI:

```bash
python -m pip install merotec-autoflow
```

Também é possível instalar direto do repositório:

```bash
python -m pip install git+https://github.com/Romero-Softwares/merotecflow.git
```

## Uso real

Na prática, a biblioteca ajuda a transformar uma automação escrita como um
script longo em uma sequência de etapas pequenas. Cada etapa recebe o mesmo
contexto, pode adicionar novos dados e deixa eventos registrados sobre início,
fim, falhas e tentativas.

Isso é útil quando você quer:

- dividir uma rotina em passos claros;
- reaproveitar etapas em fluxos diferentes;
- testar cada parte da automação sem rodar o processo inteiro;
- saber em qual etapa uma execução falhou;
- aplicar retry em etapas instáveis, como chamadas HTTP, leitura de arquivos ou
  integrações externas;
- evoluir um protótipo para algo mais organizado sem adicionar um orquestrador
  pesado.

## Exemplo

```python
from autoflow import Flow, step


@step(retries=2)
def normalize_user(ctx):
    return {"email": ctx["email"].lower()}


def make_slug(ctx):
    return {"slug": ctx["email"].split("@")[0]}


result = (
    Flow("signup")
    .add(normalize_user)
    .add(make_slug)
    .run({"email": "ADA@EXAMPLE.COM"})
)

print(result.context)
print([event.name for event in result.events])
```

Saída esperada:

```python
{"email": "ada@example.com", "slug": "ada"}
["flow_started", "step_started", "step_finished", "step_started", "step_finished", "flow_finished"]
```

## Benefícios em projetos

- **Organização:** cada função vira uma etapa independente do fluxo.
- **Observabilidade simples:** a execução gera eventos que podem ser usados em
  logs, auditoria ou diagnóstico.
- **Testabilidade:** etapas pequenas são mais fáceis de testar com `unittest`,
  `pytest` ou testes manuais.
- **Resiliência:** etapas podem ter `retries` e `delay`, evitando que falhas
  temporárias derrubem o processo na primeira tentativa.
- **Baixo acoplamento:** o fluxo usa um dicionário de contexto, sem exigir
  classes complexas ou infraestrutura externa.
- **Zero dependências no núcleo:** bom para ferramentas internas, scripts
  portáveis e ambientes controlados.

## Tipos de projetos indicados

- automações internas de escritório, suporte, atendimento ou operação;
- pipelines leves de ETL, importação, limpeza e exportação de dados;
- bots locais e rotinas agendadas;
- validadores de arquivos, formulários, planilhas ou cadastros;
- integrações simples com APIs, webhooks e sistemas internos;
- protótipos de agentes, ferramentas de IA e fluxos de decisão;
- CLIs e scripts Python que precisam crescer com mais organização.

## Processamento paralelo

`run_many` executa o mesmo fluxo para entradas independentes. Cada execução
recebe uma cópia profunda da entrada e mantém a sequência das etapas.
Os resultados seguem a ordem das entradas. Uma falha propaga `StepFailedError`
e as demais execuções já iniciadas podem concluir.

```python
from autoflow import Flow

def calcular(ctx):
    return {"dobro": ctx["n"] * 2}

if __name__ == "__main__":
    fluxo = Flow("calculo").add(calcular)
    resultados = fluxo.run_many([{"n": 2}, {"n": 3}], max_workers=2)
    print([r.get("dobro") for r in resultados])  # [4, 6]
```

O padrão usa threads para tarefas de entrada e saída. Proteja recursos
compartilhados pelas funções. Para cálculo intensivo, use `executor="process"`
em um script com a proteção `__main__` acima. Use funções importáveis no nível
do módulo com `.add(funcao)`. Lambdas e funções substituídas por `@step` podem
falhar na serialização. Entradas, saídas e exceções precisam aceitar pickle.

## Cron e filas distribuídas

Instale os extras desejados na raiz do projeto.

```bash
python -m pip install -e ".[cron,queue]"
```

Para cron local, basta o extra `cron`. O primeiro disparo ocorre no próximo
horário correspondente à expressão de cinco campos em UTC.

```python
from autoflow import Flow
from autoflow.scheduler import Scheduler

agenda = Scheduler()
agenda.add_flow("*/5 * * * *", Flow("aviso").add(lambda ctx: print("Ativo")))
agenda.run_forever()
```

O loop bloqueia a thread atual e aceita um `threading.Event` para parada.
O agendador executa callbacks em sequência, registra erros em log e agrupa
atrasos em um disparo. A agenda fica em memória e não recupera horários
perdidos durante reinícios. Use uma instância por agenda para evitar duplicatas.

Para distribuir tarefas, salve o exemplo abaixo em `tarefas.py`. Configure
`AUTOFLOW_BROKER` e `AUTOFLOW_BACKEND` em todos os hosts com URLs do Redis
compartilhado. Para desenvolvimento com Redis local, use respectivamente
`redis://localhost:6379/0` e `redis://localhost:6379/1`.

```python
import os
from autoflow import Flow
from autoflow.queue import FlowQueue

fila = FlowQueue(os.environ["AUTOFLOW_BROKER"], os.environ["AUTOFLOW_BACKEND"])
app = fila.app

def calcular(ctx):
    return {"dobro": ctx["n"] * 2}

fila.register(Flow("calculo").add(calcular, retries=2), queue="calculos")

if __name__ == "__main__":
    from autoflow.scheduler import Scheduler

    def enviar():
        tarefa = fila.enqueue("calculo", {"n": 5})
        print(tarefa.id, flush=True)

    agenda = Scheduler()
    agenda.add("envio", "*/5 * * * *", enviar)
    agenda.run_forever()
```

Execute o worker em cada host com o mesmo código e o extra `queue`.
Para Windows, prefira um worker Linux em WSL ou contêiner.

```bash
python -m celery -A tarefas:app worker -Q calculos --loglevel=INFO
```

Inicie a agenda com `python tarefas.py` em outro terminal. Para envio avulso
e consulta, use o exemplo abaixo em um processo cliente.

```python
from tarefas import fila

tarefa = fila.enqueue("calculo", {"n": 9}, countdown=2)
print(fila.result(tarefa.id).state)
print(tarefa.get(timeout=30))  # {'n': 9, 'dobro': 18}
```

`fila.cancel(id)` solicita a revogação de uma tarefa pendente. Uma tarefa
em curso pode terminar. O worker devolve o contexto final em JSON e comunica
falhas de etapa como `RuntimeError`. Mantenha dados e chaves compatíveis com
JSON. A confirmação tardia permite reentregas, então use operações idempotentes.

## Recursos iniciais

- API pública enxuta: `Flow`, `step`, `FlowResult` e `FlowEvent`.
- Contexto compartilhado entre etapas.
- Merge automático de resultados em formato de dicionário.
- Retry por etapa com atraso opcional.
- Decorator flexível: `@step`, `@step("nome")` ou `@step(name="nome")`.
- Eventos para observabilidade simples, incluindo falha do fluxo.
- Resultado com helpers como `get`, `elapsed` e `events_named`.
- Validações claras para nomes, contexto inicial, retries e delay.
- Núcleo sem dependências externas e extras opcionais para cron e filas.
