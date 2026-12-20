# Calango Agro — Atividade 03 (Prefect)

Aluno: Heraldo Moraes

Projeto de orquestração climática para a Calango Agro. A carteira entregue contém 40 apólices distribuídas em 20 municípios de Minas Gerais.

## Arquitetura

- Prefect 3.7.6 com API/UI e Postgres em Docker Compose.
- Grupo de trabalho `calango-pool` do tipo `process`; o processo trabalhador e o código dos fluxos ficam na imagem construída pelo Dockerfile.
- A coleta é um implantação diária às 06:00, no fuso `America/Sao_Paulo`.
- Cada município distinto é consultado uma vez. O Prefect envia as tarefas para um `ThreadPoolTaskRunner` com até 10 tarefas de I/O concorrentes.
- Open-Meteo fornece os 30 acumulados diários anteriores, a previsão de hoje mais os seis dias seguintes e uma temperatura atual. OpenWeatherMap fornece a segunda temperatura atual em Celsius.
- A automação de implantação configurada em `prefect.yaml` inicia o fluxo de indenização somente quando a execução da implantação de coleta chega ao estado `Completed`. A implantação de indenização não tem agendamento.
- Todos os processos trabalhadores montam o volume nomeado `calango-audit`. A coleta grava o JSON diário e uma soma de verificação SHA-256; o fluxo de indenização lê o arquivo desse volume e valida a soma de verificação antes de calcular.
- O arquivo `latest_success.json` contém apenas a data de referência e o soma de verificação. Ele só é atualizado quando a coleta não ultrapassa o limite de falhas.

## Como executar

1. Instale Docker Desktop com Docker Compose disponível.
2. Na raiz do repositório, copie `.env.example` para `.env` e altere `POSTGRES_PASSWORD` para uma senha local.
3. Suba Postgres, servidor Prefect, grupo de trabalho e processo trabalhador:

   ```powershell
   docker compose -f docker-compose.yml up -d --build
   ```

4. Cadastre a chave real da OpenWeatherMap no Secret Block. O terminal solicita a entrada oculta; a chave não é argumento de linha de comando, arquivo do repositório nem log:

   ```powershell
   docker compose -f docker-compose.yml run --rm prefect-worker python scripts/configure_secret.py
   ```

5. Registre as implantações e a automação definida em `prefect.yaml`:

   ```powershell
   docker compose -f docker-compose.yml run --rm prefect-worker python deploy.py
   ```

6. Acesse [http://localhost:4200](http://localhost:4200). Na área **Grupos de trabalho (Work Pools)**, confirme `calango-pool` e o processo trabalhador ativo. Na área **Implantações (Deployments)**, confira `coleta-clima-diaria` e `indenizacao-apos-coleta`. Na área **Automações (Automations)**, confirme o gatilho que observa o estado Completed (concluído) da coleta e a ação que executa a indenização.
7. Para iniciar a coleta manual, acesse **Implantações (Deployments) → coleta-clima-diaria → Executar (Run)**. A indenização é iniciada pela automação depois que a coleta é concluída com sucesso.

Para acompanhar os serviços:

```powershell
docker compose -f docker-compose.yml ps
docker compose -f docker-compose.yml logs -f prefect-worker
```

## Demonstrar uma coleta com falha

Depois de cadastrar e validar a chave real, para produzir a evidência de bloqueio:

1. Na interface do Prefect, abra **Blocos (Blocks)** e altere temporariamente o Bloco de segredo (Secret Block) para um texto de teste inválido.
2. Execute manualmente `coleta-clima-diaria`.
3. Confirme que as tarefas tentam novamente, a coleta termina em **Failed** (falha) por ultrapassar 20% e não surge uma execução de indenização disparada pela automação.
4. Restaure imediatamente a chave válida no Secret Block. Não use uma chave real nos prints, comandos, repositório ou logs.

## Regras implementadas

- **Crescimento e demora:** `.submit()` cria uma execução de tarefa por município distinto; o runner do Prefect processa chamadas de rede concorrentemente, sem threads escritas à mão.
- **Falha de API:** cada tarefa tem três tentativas automáticas. Depois das tentativas, as outras tarefas continuam e a falha fica registrada. Acima de 20% dos municípios com falha, a execução da coleta termina no estado Failed (falha) e não publica o ponteiro de sucesso; portanto, a automação não é iniciada.
- **Notebook desligado:** o servidor Prefect e os processos trabalhadores ficam em serviços Docker independentes, com agendamento diário e estado persistido em Postgres.
- **Pagamento indevido e divergência:** diferença de temperatura acima de 3 °C marca o município como suspeito. Chuva de 30 dias igual a 0 mm também é encaminhada a conferência manual quando poderia acionar o gatilho. Município suspeito ou com falha não gera indenização nem alerta.
- **Prova para auditoria:** cada município, valores diários de chuva, temperaturas, resultado de cada apólice e decisão ficam em JSON datado no volume compartilhado, acompanhados por SHA-256.
- **Chave exposta:** a chave é lida de um Secret Block. A resposta HTTP é tratada sem `raise_for_status()`, porque essa exceção inclui a URL com os parâmetros da solicitação.

## Saídas de auditoria

No volume Docker `calango-audit`:

- `/data/YYYY-MM-DD/coleta.json` e `coleta.json.sha256`
- `/data/YYYY-MM-DD/indenizacoes.json` e `indenizacoes.json.sha256`
- `/data/latest_success.json` e seu soma de verificação

O soma de verificação da coleta também é gravado no ponteiro e conferido antes do cálculo de indenizações. Para ler os arquivos no container:

```powershell
docker compose -f docker-compose.yml exec prefect-worker sh -c "find /data -maxdepth 2 -type f -print"
```

## Evidências

O arquivo `EVIDENCIAS.md` registra as verificações locais e as capturas que ainda precisam ser feitas após iniciar o ambiente. Não há prints de execução real nesta entrega: a chave OpenWeatherMap não foi fornecida e os serviços ainda precisam ser iniciados no Docker do usuário. Não use capturas simuladas como evidência de execução real.

## Referências técnicas

- [Prefect — executores de tarefas](https://docs.prefect.io/v3/concepts/task-runners)
- [Prefect — gatilhos de implantação](https://docs.prefect.io/v3/how-to-guides/automations/creating-deployment-triggers)
- [Open-Meteo — Forecast API](https://open-meteo.com/en/docs)
- [OpenWeatherMap — Current Weather Data](https://openweathermap.org/api/current)
