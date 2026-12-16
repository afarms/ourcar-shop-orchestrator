# ourcar-shop-orchestrator

O orquestrador coordena a compra desde a reserva do veículo até a retirada. Se o comprador desistir ou uma etapa falhar, o serviço acompanha as ações necessárias para desfazer a operação.

O serviço usa Java 21 e Spring Boot 3.5.16, com SQS para a troca de mensagens e DynamoDB para registrar o progresso de cada compra.

## Máquina de estados

As setas mostram o que faz a compra mudar de estado. Os nomes dos estados seguem a [implementação da SAGA](src/main/java/com/ourcar/orchestrator/saga/core/entity/Saga.java).

```mermaid
stateDiagram-v2
    [*] --> STARTED : CreateOrderSaga
    STARTED --> WAITING_PAYMENT : Veículo reservado
    WAITING_PAYMENT --> CONFIRMING_SALE : Pagamento aprovado no prazo
    CONFIRMING_SALE --> WAITING_PICKUP : Venda confirmada pelo Sales
    WAITING_PICKUP --> COMPLETED : Veículo retirado
    CONFIRMING_SALE --> COMPLETED : Retirada após confirmação do Inventory
    COMPLETED --> [*]

    [*] --> CANCELING : Desistência antes da criação
    STARTED --> CANCELING : Indisponibilidade ou desistência
    WAITING_PAYMENT --> CANCELING : Falha, expiração ou desistência
    CONFIRMING_SALE --> CANCELING : Desistência
    WAITING_PICKUP --> CANCELING : Desistência
    CANCELING --> CANCELED : Compensações confirmadas
    CANCELED --> [*]
```

### Da reserva à retirada

| Etapa | Ação do orquestrador |
| --- | --- |
| Reserva | Ao receber `CreateOrderSaga`, solicita a reserva com `ReserveVehicle`. Quando o Inventory responde com `VehicleReserved`, fixa o preço e o prazo de pagamento, atualiza o pedido para `RESERVED` e solicita `CreatePayment`. |
| Pagamento | Se a aprovação ocorrer antes do vencimento, define os IDs de `ConfirmSale` e `CompleteOrder` na mesma revisão e envia `ConfirmSale` ao Inventory. |
| Confirmação | Após a confirmação do Inventory, envia `CompleteOrder` ao Sales com a revisão original e o `inventoryConfirmationMessageId`. Quando o Sales confirma a operação, solicita o e-mail `READY_FOR_PICKUP`. |
| Retirada | O evento `OrderPickedUp` conclui a compra mesmo que a resposta do Sales ainda esteja em trânsito, desde que o Inventory já tenha confirmado a venda. |

### Cancelamento e compensações

A SAGA permanece em `CANCELING` até que os serviços confirmem todas as compensações necessárias. Ao chegar a `CANCELED`, o orquestrador solicita o e-mail `ORDER_CANCELED` assim que dispõe do endereço do comprador.

| Situação | Como a SAGA responde |
| --- | --- |
| Desistência antes de `CreateOrderSaga` | Mantém o cancelamento e usa a mensagem de criação tardia apenas para obter o e-mail do comprador. |
| Veículo indisponível | Cancela o pedido sem solicitar a liberação de uma unidade que o Inventory não reservou. |
| Desistência antes da aprovação ou falha de pagamento | Cancela o pedido e o pagamento, se houver, e solicita a liberação da reserva mesmo que a resposta do Inventory ainda esteja em trânsito. |
| Desistência após a aprovação | Aguarda o estorno ou a confirmação de que não houve cobrança, solicita a liberação com `releaseSoldUnit=true` e só envia `CancelOrder` ao Sales após a liberação. |
| Aprovação tardia | Solicita `CancelPayment(LATE_APPROVAL)` para reconciliar a cobrança, inclusive se o pedido já estiver cancelado. |

## Contratos e entrega

| Fila | Mensagens v1 |
| --- | --- |
| `orchestrator-command-queue`, entrada | `CreateOrderSaga`, `CancelOrderSaga`, `OrderPickedUp`, `VehicleReserved`, `VehicleUnavailable`, `PaymentApproved`, `PaymentFailed`, `SagaActionApplied` |
| `vehicle-inventory-command-queue` | `ReserveVehicle`, `ConfirmSale`, `ReleaseReservation` |
| `sales-command-queue` | `UpdateOrderStatus` com `RESERVED`, `CompleteOrder` com `WAITING_PICKUP`, `CancelOrder` |
| `payment-command-queue` | `CreatePayment`, `CancelPayment` |
| `notification-command-queue` | `SendEmail` para retirada e cancelamento |
| `orchestrator-command-queue`, evento interno | `PaymentFailed(PAYMENT_EXPIRED)` |

O adaptador valida o produtor, a versão, os UUIDs, a moeda e o conteúdo de cada mensagem. Para identificar a ação confirmada, o orquestrador confere o ID e a revisão do comando.

O serviço armazena `buyerEmail` e o inclui em `CreatePayment` e `SendEmail`. A Notification Lambda cuida do envio SMTP e das novas tentativas sem bloquear a SAGA. Em caso de falha, os logs registram identificadores e tipos de erro, sem expor o e-mail ou o conteúdo da mensagem.

## Persistência e entrega confiável

O domínio e as portas ficam em `saga/core`. O controller interno recebe eventos tipados e o presenter monta as mensagens. O `SagaPersistenceAdapter` converte os dados do domínio para o contrato `SagaRepository`, implementado pelo `DynamoSagaRepository` com o AWS SDK v2.

| Mecanismo | Como funciona |
| --- | --- |
| Gravação atômica | Na tabela com chave primária `sagaId`, uma única operação `TransactWriteItems` verifica a versão e grava o estado, a entrada `INBOX#<messageId>` e as saídas `OUTBOX#<messageId>`. |
| Deduplicação | O consumidor confirma a mensagem no SQS após concluir a transação ou verificar que já a processou. |
| Publicação | O publicador reserva cada item da outbox por um minuto com uma escrita condicional. Se houver falha, reutiliza o mesmo ID e conteúdo, inclusive quando o SQS pode ter aceitado o envio anterior. |

### Expiração e retenção

Ao criar o pagamento, o orquestrador registra o prazo na SAGA e grava o temporizador `EXPIRY#<sagaId>` com `expiresAt` em segundos Unix. O agendador consulta o índice `status-paymentDeadline-index` e faz uma leitura consistente da SAGA para verificar o vencimento, independentemente de quando o DynamoDB remover o temporizador.

A verificação de versão garante que apenas um evento `PaymentFailed(PAYMENT_EXPIRED)` entre na outbox. O mesmo índice permite localizar envios disponíveis com `status=OUTBOX` e usa `paymentDeadline` em UTC com precisão fixa.

O TTL se aplica aos temporizadores, às entradas da inbox e aos estados finais. SAGAs ativas e envios pendentes continuam disponíveis para processamento.

## Perfis e execução

| Variável | Finalidade |
| --- | --- |
| `SPRING_PROFILES_ACTIVE` | `local` (padrão) para execução em memória ou `prod` para DynamoDB e SQS |
| `AWS_REGION` | Região da tabela e das filas |
| `SAGA_STATE_TABLE_NAME` | Padrão `ourcar-shop-saga-state` |
| `ORCHESTRATOR_COMMAND_QUEUE_URL` | Fila de entrada e envio de expiração |
| `INVENTORY_COMMAND_QUEUE_URL`, `SALES_COMMAND_QUEUE_URL` | Filas de estoque e vendas |
| `PAYMENT_COMMAND_QUEUE_URL`, `NOTIFICATION_COMMAND_QUEUE_URL` | Filas de pagamento e notificações |
| `SAGA_PAYMENT_TIMEOUT` | Prazo de pagamento, padrão `PT30M` |
| `SAGA_EXPIRY_POLL` | Intervalo do agendador de expiração, padrão `PT15S` |
| `SAGA_OUTBOX_POLL` | Intervalo do publicador, padrão `PT1S` |
| `SAGA_RETENTION` | Retenção de deduplicação e estados terminais, padrão `P30D` |
| `SERVER_PORT` | Porta do Actuator, padrão `8083` |

Com Java 21 e Maven, escolha o comando conforme o objetivo.

| Comando | Finalidade |
| --- | --- |
| `mvn spring-boot:run` | Iniciar o serviço em memória, sem clientes AWS |
| `mvn -B test` | Executar os testes unitários sem Docker ou AWS |
| `mvn -B -Pintegration clean verify` | Executar também os testes de integração com DynamoDB Local via Testcontainers e gerar a cobertura (requer Docker) |

O teste `DynamoSagaIT` verifica transações condicionais, consulta de prazos, deduplicação e reservas de publicação.

## Cobertura e SonarQube Cloud

O JaCoCo reúne a cobertura dos testes unitários e de integração em `target/site/jacoco/`. Abra `index.html` para consultar o relatório local ou confira a importação de `jacoco.xml` no [CI](.github/workflows/ci.yml).

## Publicação

A cada push na `main`, o job `verify` do [CI/CD](.github/workflows/cd.yml) valida o commit integrado. O job `publish` fica bloqueado se os testes falharem, se faltar o token, se o Quality Gate reprovar o código ou se o SonarQube demorar mais de 300 segundos para responder.

Para publicar a imagem, o estágio Docker `verified` usa o JAR validado na mesma execução. Se a tag imutável do commit já existir no ECR, o CD reutiliza a imagem. Para compilar localmente a partir do código-fonte, execute `docker build .`.

| Execução manual | Resultado |
| --- | --- |
| `ci.yml` | Analisa a `main` sem publicar |
| `cd.yml` | Valida o código e publica no ECR. Desmarque `deploy_to_eks` para pular a atualização do EKS. |
