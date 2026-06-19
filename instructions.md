# Contexto da atividade

Voce é um arquiteto de solucoes da databricks e precisa construir um workshop para seu cliente, com duração de 2 horas, envolvendo teoria e demonstração. Imagine que a teoria pode ser exposta via notebooks visuais da databricks ao inves de Deck de slides. Ao fim, esses notebooks podem ser compartilhados com o cliente como entregavel. A ideia é que o workshop seja hands-on e dure cerca de 2 horas.

O tema central pedido pelo cliente comp prioridade é o foco em modelagem dimensional de dados. Hoje eles fazem modelagem sem CONSTRAINTS, porem querem montar um roadmap de boas praticas de modelagem e esse workshop sera uma base para isso. A ideia é criar um modelo dimensional para alimentar a visao do cubo analitico para o Power BI. Hoje, a camada gold do cliente é dividida entre trusted (dimensional) e refined (uma visao de cubo, para levar ao power BI), entao leve isso em consideracao para montar um workshop condizente com a realidade do cliente.


Para isso, precisamos criar dominios de dados sintéticos, que sejam heterogeneos e representativos o suficiente, com variabilidade de dados. Os principaos dominiots para eles sao:

- Cobranca extra judicial
- Credito para correspondente bancario
- Financeiro
- Auditoria

# Cenario e caso de uso a ser representado
Sugestao de cenario hipotetico/caso de uso do cliente: “modelagem e produtos de dados que envolvam Localizacao de agencias, municipios. Mapeamento dos municipios, tem os dados de operacao de credito, seguros, correspondentes (empresas autorizadas pela bbts que transacionam em nome do bb). Quem sao os bons pagadores e maus pagadores?”

# Ferramentas utilizadas 
Algumas ferramentas da Databricks que devem ser demonstradas:
- Boas praticas de modelagem de dados
- Qualidade de dados
- Modelagem deve ser feita utilizando linguagem SQL, preferencialmente
- Metric views (porem isso deveria ser apenas um “extra”, dado que o cliente usa Power BI e metric views nao sao mais suportadas por Power BI)
- Criacao de algo semelhante a um cubo analitico utilizando views materializadas (e o extra de como isso poderia ser feito fazendo metric views tambem)
- Criacao de sala Genie
- Breve demonstracao de Lakeflow designer
- Lembre-se, metadados de tabela e colunas sao essenciais aqui
- Claude tem liberdade criativa para sugeris alguma outra ferramenta da Databricks que possa encantar o cliente dado o contexto proposto

# Infraestrutura
Informacoes para construcao da demonstracao:
- Workspace: https://adb-984752964297111.11.azuredatabricks.net/
- Catalogo a ser criado: workshop_bbts
- Schema: claude tera liberdade para determinar nomes condizentes e estrutura de schemas/tabelas
- Esses assets serao compartilhados com o cliente, portanto crie uma estrutura de pastas compartilhavel para o workshop (e que eu possa subir no GITHUB manualmente depois)
- Informacoes como catalogo e demais infos devem ser parametrizadas, para facilitar compartilhamento com cliente e permitir que eles insiram os parametros deles.