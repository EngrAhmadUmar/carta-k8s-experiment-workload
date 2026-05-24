FROM node:20-bookworm-slim

RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates curl bash \
  && rm -rf /var/lib/apt/lists/*

# kubectl for failure injection and resource monitoring inside tests
RUN curl -fsSL "https://dl.k8s.io/release/$(curl -L -s https://dl.k8s.io/release/stable.txt)/bin/linux/amd64/kubectl" \
    -o /usr/local/bin/kubectl && chmod +x /usr/local/bin/kubectl

WORKDIR /app
COPY package.json package-lock.json* ./
RUN npm install --omit=dev=false

COPY tsconfig.json ./
COPY protobuf ./protobuf
COPY src ./src
COPY scripts ./scripts

RUN npm run build:protobuf

ENV CI=true
ENV NODE_ENV=production

# Mount kubeconfig at runtime: docker run -v $KUBECONFIG:/kube/config -e KUBECONFIG=/kube/config ...
VOLUME ["/app/multi-node-results"]
CMD ["npm", "test"]
