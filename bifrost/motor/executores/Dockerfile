# Atualizar o digest ao adotar uma versão corrigida da imagem base da AWS.
FROM public.ecr.aws/lambda/python:3.12@sha256:48bd13aec8f91f8f65b5d241ebef65cba934e87cfa5a503431085e623f32189d
ENV PYTHONDONTWRITEBYTECODE=1
COPY bifrost/motor/executores/requirements.txt ${LAMBDA_TASK_ROOT}/requirements.txt
RUN pip install --no-cache-dir --no-compile -r ${LAMBDA_TASK_ROOT}/requirements.txt
COPY bifrost/__init__.py ${LAMBDA_TASK_ROOT}/bifrost/__init__.py
COPY bifrost/motor/__init__.py ${LAMBDA_TASK_ROOT}/bifrost/motor/__init__.py
COPY bifrost/motor/executores/ ${LAMBDA_TASK_ROOT}/bifrost/motor/executores/
RUN chmod -R a+rX ${LAMBDA_TASK_ROOT}/
CMD ["bifrost.motor.executores.lambda.extract.lambda_handler"]
