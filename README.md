# Wallet Core + Balances

Exemplo de arquitetura orientada a eventos com Kafka, dois microsserviços e um banco PostgreSQL próprio para cada serviço. O Wallet Core deste repositório é uma implementação mínima independente.

## Executar

Requisitos: Docker e Docker Compose. Na raiz do projeto:

```sh
docker compose up -d --build
docker compose ps
```

O Compose cria o tópico e aguarda Kafka e os bancos; cada aplicação cria suas tabelas e insere os dados iniciais automaticamente. Na primeira execução, aguarde o download das imagens e a inicialização dos serviços. As senhas do Compose são apenas para demonstração local.

Contas iniciais:

| Conta | ID | Saldo inicial |
|---|---|---:|
| Alice | `11111111-1111-4111-8111-111111111111` | 1000.00 |
| Bob | `22222222-2222-4222-8222-222222222222` | 500.00 |

Consulte as chamadas prontas em [api.http](api.http), ou execute:

```sh
curl http://localhost:3003/balances/11111111-1111-4111-8111-111111111111
curl -X POST http://localhost:3000/transactions \
  -H 'Content-Type: application/json' \
  -d '{"account_id_from":"11111111-1111-4111-8111-111111111111","account_id_to":"22222222-2222-4222-8222-222222222222","amount":"25.50"}'
curl http://localhost:3003/balances/11111111-1111-4111-8111-111111111111
```

O saldo da consulta é eventualmente consistente: a transferência responde `201` após persistência no Wallet Core, e sua projeção pode levar alguns instantes. O valor monetário é uma string decimal com no máximo duas casas. IDs inválidos retornam `400`, conta inexistente retorna `404` e saldo insuficiente retorna `422`.

## Fluxo e persistência

1. O Wallet Core valida e grava a transferência, os saldos de origem/destino e um evento na tabela outbox, na mesma transação PostgreSQL.
2. O publicador envia eventos pendentes ao tópico `wallet.transactions` e somente então os marca como publicados. Uma falha pode gerar nova publicação.
3. O Balances consome desde o início com o grupo `balances`, aplica as duas alterações e registra o ID do evento na mesma transação. Eventos repetidos são ignorados. O offset Kafka só é confirmado depois do commit no banco.

O tópico tem uma partição para preservar a ordem de publicação. Os bancos e o Kafka usam volumes persistentes; reiniciar os contêineres não reaplica os seeds às contas existentes. Os três volumes devem ser mantidos ou restaurados juntos: apagar apenas o banco de saldos ou apenas o Kafka compromete a reconstrução da projeção. Para apagar **todos os dados deste projeto** e voltar aos seeds, use `docker compose down -v`. Para apenas parar os contêineres, use `docker compose down`. Acompanhe falhas com `docker compose logs -f wallet balances`.

Esta demonstração usa credenciais locais, uma partição e uma única instância de cada serviço; não é uma configuração de produção.

## Teste de integração

Em uma instalação com volumes novos e os serviços já iniciados, execute `python3 -m unittest discover -s tests`. O teste altera os saldos, republica um evento e reinicia o Balances e o Kafka; não o execute sobre dados que deseje preservar.
