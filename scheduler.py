from kubernetes import client, config, watch
import argparse, math


def load_client(kubeconfig: str | None):
    if kubeconfig:
        
        config.load_kube_config(config_file=kubeconfig)
    else:
        
        config.load_incluster_config()
    return client.CoreV1Api()


def bind_pod(api, pod, node_name: str):
    #Crea un binding: este Pod → este Node
    target = client.V1ObjectReference(kind="Node", name=node_name)
    meta  = client.V1ObjectMeta(name=pod.metadata.name)
    body = client.V1Binding(target=target, metadata=meta)

    api.create_namespaced_binding(pod.metadata.namespace, body)


def node_tolerates_taints(node, pod):
    taints = node.spec.taints or []
    tolerations = pod.spec.tolerations or []
    if not taints:
        return True
    for taint in taints:
        tolerated = any(
            tol.key == taint.key and
            (tol.effect == taint.effect or tol.effect is None) and
            (tol.operator == "Exists" or tol.value == taint.value)
            for tol in tolerations
        )
        if not tolerated:
            return False
    return True


def choose_node(api, pod) -> str:


    """
    Politica extendida: 
    -quedarse solo con nodos que el pod pueda tolerar.
    -Dentro, priorizar nodos con label env=prod
    -Entre los candidatos finales, elegir el nodo con menos pods
    """
    all_nodes = api.list_node().items

    #Taint-aware

    taint_ok_nodes = [
        n for n in all_nodes
        if node_tolerates_taints(n,pod)
    ]

    #si ningun nodo tolera el pod, se hace el fallback a todos los nodos
    base_nodes = taint_ok_nodes if taint_ok_nodes else all_nodes

    # Filtrar nodos por label env=prod
    prod_nodes = [
        n for n in base_nodes
        if "env" in (n.metadata.labels or {}) and
           n.metadata.labels["env"] == "prod"
    ]

    #Si no hay nodos etiquetados como env=prod, usar base_nodes

    nodes = prod_nodes if prod_nodes else base_nodes
    pods = api.list_pod_for_all_namespaces().items

    min_cnt, pick = math.inf, nodes[0].metadata.name

    for n in nodes:
        cnt = sum(
            1 for p in pods
            if p.spec.node_name == n.metadata.name
        )
        if cnt < min_cnt:
            min_cnt, pick = cnt, n.metadata.name

    return pick



def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--scheduler-name", default="my-scheduler")
    parser.add_argument("--kubeconfig", default=None)
    args = parser.parse_args()

    api = load_client(args.kubeconfig)   

    print(f"[watch-student] scheduler starting… name={args.scheduler_name}", flush=True)

    w = watch.Watch()
    # Stream Pod events across all namespaces
    for evt in w.stream(
        client.CoreV1Api().list_pod_for_all_namespaces,
        _request_timeout=60
    ):
        obj = evt["object"]
        if obj is None or not hasattr(obj, "spec"):
            continue

        # Solo actuar sobre pods PENDING para el scheduler:
        if (
            not obj.spec.node_name
            and obj.spec.scheduler_name == args.scheduler_name
        ):
            node = choose_node(api, obj)
            bind_pod(api, obj, node)
            print(f"Bound {obj.metadata.name} -> {node}", flush=True)


if __name__ == "__main__":
    main()
