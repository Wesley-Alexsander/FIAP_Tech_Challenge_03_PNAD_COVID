# PNAD COVID-19: quem foi testado e quem testou positivo

Tech Challenge da Fase 3 da pós-graduação em Data Analytics da FIAP (POSTECH).

O projeto trata os microdados da PNAD COVID-19, do IBGE, em um pipeline na AWS e analisa testagem, positividade e internação de julho a outubro de 2020.

## Pipeline

| Camada | Arquivo | O que faz |
|---|---|---|
| SOR | `pipeline/carrega-sor-pnad_bases.py` | carrega os arquivos mensais no S3 com AWS Glue |
| SOT | `pipeline/sot-pnad.py` | padroniza as colunas e une os meses |
| SPEC | `pipeline/spec-pnad.py` | traduz os códigos, cria mês e faixa etária e publica no Athena |
| Dicionário | `pipeline/limpeza dicionario-recipe.json` | receita do DataBrew para o dicionário do IBGE |

A análise está em `analise_pnad_covid.ipynb`. Troque `SEU-BUCKET` pelo nome do seu bucket no S3.

## O que os dados mostram

| Escolaridade | Taxa de testagem | Positivos entre os testados |
|---|---:|---:|
| Alta | 18,95% | 22,23% |
| Média | 13,38% | 25,72% |
| Baixa | 8,35% | 24,40% |

- **Acesso ao teste:** pessoas com alta escolaridade fizeram mais que o dobro de testes das pessoas com baixa escolaridade, em proporção.
- **Positividade:** subiu de 22,65% em julho para 24,94% em outubro.
- **Comorbidades:** entre os positivos, a internação foi de 4,59% com diabetes e 1,17% sem; com hipertensão, 3,55% e 0,96%.

## Limitações

- Os números contam respostas da pesquisa, sem aplicar os pesos amostrais do IBGE. Eles descrevem a amostra e não estimam a população.
- A pesquisa entrevista os mesmos domicílios em meses seguidos, então uma pessoa pode aparecer mais de uma vez.
- As diferenças são associações e não provam causa.

## Dados

Os microdados não estão no repositório, por causa do tamanho. Baixe na [página da PNAD COVID-19 do IBGE](https://www.ibge.gov.br/estatisticas/sociais/trabalho/27946-divulgacao-semanal-pnadcovid1.html).
