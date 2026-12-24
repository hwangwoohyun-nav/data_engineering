terraform {
  required_version = ">= 1.17.0"
  required_providers {
    kubernetes = { source = "hashicorp/kubernetes", version = "~> 3.6" }
    helm       = { source = "hashicorp/helm", version = "~> 3.3" }
  }
}

variable "context" {
  type    = string
  default = "kind-learn"
}

variable "namespace" {
  type    = string
  default = "learn-tf-09"
}

variable "replicas" {
  type    = number
  default = 1
}

variable "message" {
  type    = string
  default = "hello from terraform"
}

provider "kubernetes" {
  config_path    = "~/.kube/config"
  config_context = var.context # 항상 명시: 실수로 다른 클러스터를 건드리지 않도록
}

provider "helm" {
  kubernetes = {
    config_path    = "~/.kube/config"
    config_context = var.context
  }
}

resource "kubernetes_namespace_v1" "ns" {
  metadata {
    name = var.namespace
  }
}

resource "kubernetes_config_map_v1" "cfg" {
  metadata {
    name      = "web-config"
    namespace = kubernetes_namespace_v1.ns.metadata[0].name
  }
  data = {
    "index.html" = "<h1>${var.message}</h1>\n"
  }
}

resource "kubernetes_deployment_v1" "web" {
  metadata {
    name      = "web"
    namespace = kubernetes_namespace_v1.ns.metadata[0].name
    labels    = { app = "web" }
  }
  spec {
    replicas = var.replicas
    selector {
      match_labels = { app = "web" }
    }
    template {
      metadata {
        labels = { app = "web" }
        # ConfigMap 내용이 바뀌면 Pod 를 굴린다 (kubectl 에는 없는 패턴)
        annotations = { "learn/config-hash" = sha256(kubernetes_config_map_v1.cfg.data["index.html"]) }
      }
      spec {
        container {
          name  = "nginx"
          image = "nginx:1.27-alpine"
          port {
            container_port = 80
          }
          volume_mount {
            name       = "html"
            mount_path = "/usr/share/nginx/html"
          }
        }
        volume {
          name = "html"
          config_map {
            name = kubernetes_config_map_v1.cfg.metadata[0].name
          }
        }
      }
    }
  }
  wait_for_rollout = true
}

resource "kubernetes_service_v1" "web" {
  metadata {
    name      = "web"
    namespace = kubernetes_namespace_v1.ns.metadata[0].name
  }
  spec {
    selector = { app = "web" }
    port {
      port        = 80
      target_port = 80
    }
  }
}

# 임의의 매니페스트: 프로바이더가 리소스 타입을 몰라도(CRD 등) 쓸 수 있다. plan 때 API 서버가 필요하다.
resource "kubernetes_manifest" "quota" {
  manifest = {
    apiVersion = "v1"
    kind       = "ResourceQuota"
    metadata = {
      name      = "pods-quota"
      namespace = kubernetes_namespace_v1.ns.metadata[0].name
    }
    spec = {
      hard = { pods = "10" }
    }
  }
}

# Helm: 로컬 차트 (네트워크 없이)
resource "helm_release" "hello" {
  name      = "hello"
  chart     = "${path.module}/charts/hello"
  namespace = kubernetes_namespace_v1.ns.metadata[0].name
  set = [
    { name = "message", value = "from helm" },
  ]
  wait = true
}

output "service_cluster_ip" {
  value = kubernetes_service_v1.web.spec[0].cluster_ip
}

output "deployment_generation" {
  value = kubernetes_deployment_v1.web.metadata[0].generation
}

output "helm_status" {
  value = helm_release.hello.status
}
