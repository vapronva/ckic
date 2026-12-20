package caddy

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/rs/zerolog/log"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/validate/content"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/apimachinery/pkg/util/validation"
	appsv1ac "k8s.io/client-go/applyconfigurations/apps/v1"
	corev1ac "k8s.io/client-go/applyconfigurations/core/v1"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	"k8s.io/client-go/kubernetes"
)

const (
	CaddyfileKey = "Caddyfile"

	caddyBinary                 = "caddy"
	fieldManager                = "ckic"
	volumeNameCaddyConfig       = "caddy-config"
	volumeNameData              = "opt-data"
	volumeNameConfig            = "opt-config"
	volumeNameDrain             = "caddy-drain"
	drainDirectory              = "/run/caddy-drain"
	drainDirEnv                 = "CADDY_DRAIN_DIR"
	adminOriginEnv              = "CKIC_ADMIN_SHA256"
	ciliumNodeLoadBalancerClass = "io.cilium/node"
	adminProbePath              = "/config/admin/listen"
	readinessProbePath          = "/config/apps/http/http_port"
	probeTimeoutSeconds         = 3
)

type trafficPort struct {
	name     string
	port     int32
	protocol corev1.Protocol
}

var trafficPorts = []trafficPort{
	{"http-tcp", 80, corev1.ProtocolTCP},
	{"http-udp", 80, corev1.ProtocolUDP},
	{"https-tcp", 443, corev1.ProtocolTCP},
	{"https-udp", 443, corev1.ProtocolUDP},
}

var podFieldEnvVars = []struct{ name, fieldPath string }{
	{"CKIC_POD_NAME", "metadata.name"},
	{"CKIC_NODE_NAME", "spec.nodeName"},
	{"CKIC_POD_IP", "status.podIP"},
}

type DeployOptions struct {
	Clientset           kubernetes.Interface
	Namespace           string
	BootConfigMapName   string
	CaddyImage          string
	ImagePullPolicy     corev1.PullPolicy
	PrePullImage        bool
	EnableCiliumLB      bool
	UseHostNetwork      bool
	HostNetworkOverlap  bool
	EnvSecretName       string
	EnvSecretKeys       []string
	DataVolumePVC       string
	ConfigVolumePVC     string
	CaddyAdminOriginKey string
}

type Pod struct {
	Name           string
	IP             string
	ContainerID    string
	AdminPort      int32
	Overlap        bool
	awaitingConfig bool
}

func (o DeployOptions) Validate() error {
	if o.UseHostNetwork && o.EnableCiliumLB {
		return errors.New("cannot combine host networking with the cilium loadbalancer")
	}
	if o.UseHostNetwork && o.CaddyAdminOriginKey == "" {
		return errors.New("host networking exposes the Caddy admin API on every node address and requires an admin origin key")
	}
	if len(o.EnvSecretKeys) > 0 && o.EnvSecretName == "" {
		return fmt.Errorf("environment keys %q require an environment secret", o.EnvSecretKeys)
	}
	for _, optional := range []struct{ kind, name string }{
		{"environment secret name", o.EnvSecretName},
		{"data PVC name", o.DataVolumePVC},
		{"config PVC name", o.ConfigVolumePVC},
	} {
		if optional.name == "" {
			continue
		}
		if err := ValidateName(optional.kind, optional.name, content.IsDNS1123Subdomain); err != nil {
			return err
		}
	}
	if o.CaddyAdminOriginKey != "" {
		if errs := content.IsDNS1123Subdomain(strings.ToLower(o.CaddyAdminOriginKey)); len(errs) > 0 {
			return fmt.Errorf("invalid admin origin key: %s", strings.Join(errs, "; "))
		}
	}
	envKeys := map[string]bool{drainDirEnv: true, prePullEnv: true, adminOriginEnv: true}
	for _, env := range podFieldEnvVars {
		envKeys[env.name] = true
	}
	for _, key := range o.EnvSecretKeys {
		if envKeys[key] {
			return fmt.Errorf("duplicate or reserved environment key %q", key)
		}
		if err := ValidateName("environment key", key, validation.IsConfigMapKey); err != nil {
			return err
		}
		envKeys[key] = true
	}
	return nil
}

func applyOptions() metav1.ApplyOptions {
	return metav1.ApplyOptions{FieldManager: fieldManager, Force: true}
}

func ApplyDeployment(ctx context.Context, opts DeployOptions, nodeName string, current *appsv1.Deployment) error {
	if err := ValidateName("instance label for node", nodeName, content.IsLabelValue); err != nil {
		return err
	}
	template := podTemplateApplyConfig(opts, nodeName, adminPort)
	hash := templateHash(template)
	if opts.HostNetworkOverlap && current != nil && current.Spec.Template.Spec.HostNetwork {
		port := podAdminPort(&current.Spec.Template.Spec)
		if hash != AppliedTemplateHash(current) {
			pods, err := opts.Clientset.CoreV1().Pods(opts.Namespace).List(ctx, managedListOptions(nodeName))
			if err != nil {
				return fmt.Errorf("checking Caddy generations on node %s: %w", nodeName, err)
			}
			port = nextAdminPort(pods.Items, port)
			if port == 0 {
				log.Debug().Str("node", nodeName).Msg("Holding Caddy rollout until an admin port is free")
				return nil
			}
		}
		if port != adminPort {
			template = podTemplateApplyConfig(opts, nodeName, port)
		}
	}
	deployment := deploymentApplyConfig(opts, nodeName, template, hash)
	if _, err := opts.Clientset.AppsV1().Deployments(opts.Namespace).
		Apply(ctx, deployment, applyOptions()); err != nil {
		return fmt.Errorf("failed to apply deployment %s: %w", DeploymentName(nodeName), err)
	}
	return nil
}

func DeleteStaleDeployments(ctx context.Context, opts DeployOptions, nodeName string) error {
	return deleteDeploymentsExcept(ctx, opts, nodeName, DeploymentName(nodeName))
}

func EnsureLoadBalancerService(ctx context.Context, opts DeployOptions, nodeName string, externalIPs []string) error {
	if !opts.EnableCiliumLB {
		return deleteServicesExcept(ctx, opts, nodeName, "")
	}
	return ApplyLoadBalancerService(ctx, opts, nodeName, externalIPs)
}

func ApplyLoadBalancerService(ctx context.Context, opts DeployOptions, nodeName string, externalIPs []string) error {
	serviceName := loadBalancerServiceName(nodeName)
	if _, err := opts.Clientset.CoreV1().Services(opts.Namespace).
		Apply(ctx, loadBalancerServiceApplyConfig(opts.Namespace, nodeName, externalIPs), applyOptions()); err != nil {
		return fmt.Errorf("failed to apply loadbalancer service %s: %w", serviceName, err)
	}
	return deleteServicesExcept(ctx, opts, nodeName, serviceName)
}

func TemplateHash(opts DeployOptions, nodeName string) string {
	return templateHash(podTemplateApplyConfig(opts, nodeName, adminPort))
}

func AppliedTemplateHash(deployment *appsv1.Deployment) string {
	return deployment.Annotations[annotationTemplateHash]
}

func templateHash(template *corev1ac.PodTemplateSpecApplyConfiguration) string {
	encoded, _ := json.Marshal(template)
	digest := sha256.Sum256(encoded)
	return hex.EncodeToString(digest[:8])
}

func podAdminPort(spec *corev1.PodSpec) int32 {
	for _, container := range spec.Containers {
		if container.Name != caddyBinary {
			continue
		}
		for _, port := range container.Ports {
			if port.Name == "admin" && port.ContainerPort == alternateAdminPort {
				return alternateAdminPort
			}
		}
	}
	return adminPort
}

func SupportsOverlap(spec *corev1.PodSpec) bool {
	if !spec.HostNetwork {
		return false
	}
	for _, container := range spec.Containers {
		if container.Name != caddyBinary {
			continue
		}
		for _, env := range container.Env {
			if env.Name == drainDirEnv && env.Value == drainDirectory {
				return true
			}
		}
	}
	return false
}

func podReady(pod *corev1.Pod) bool {
	return slices.ContainsFunc(pod.Status.Conditions, func(c corev1.PodCondition) bool {
		return c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue
	})
}

func nextAdminPort(pods []corev1.Pod, current int32) int32 {
	var serving bool
	for idx := range pods {
		pod := &pods[idx]
		if pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
			continue
		}
		if pod.DeletionTimestamp != nil {
			return 0
		}
		if !podReady(pod) {
			continue
		}
		if serving {
			return 0
		}
		serving = true
		current = podAdminPort(&pod.Spec)
	}
	if current == adminPort {
		return alternateAdminPort
	}
	return adminPort
}

func deploymentApplyConfig(opts DeployOptions, nodeName string, template *corev1ac.PodTemplateSpecApplyConfiguration, hash string) *appsv1ac.DeploymentApplyConfiguration {
	strategy := appsv1ac.DeploymentStrategy().
		WithType(appsv1.RollingUpdateDeploymentStrategyType).
		WithRollingUpdate(appsv1ac.RollingUpdateDeployment().
			WithMaxSurge(intstr.FromInt32(1)).
			WithMaxUnavailable(intstr.FromInt32(0)))
	if opts.UseHostNetwork && !opts.HostNetworkOverlap {
		strategy = appsv1ac.DeploymentStrategy().WithType(appsv1.RecreateDeploymentStrategyType)
	}
	spec := appsv1ac.DeploymentSpec().
		WithReplicas(1).
		WithStrategy(strategy).
		WithSelector(metav1ac.LabelSelector().WithMatchLabels(selectorLabels(nodeName))).
		WithTemplate(template)
	if opts.HostNetworkOverlap {
		spec.WithMinReadySeconds(5)
	}
	return appsv1ac.Deployment(DeploymentName(nodeName), opts.Namespace).
		WithLabels(ManagedLabels(nodeName)).
		WithAnnotations(map[string]string{annotationTemplateHash: hash}).
		WithSpec(spec)
}

func podTemplateApplyConfig(opts DeployOptions, nodeName string, port int32) *corev1ac.PodTemplateSpecApplyConfiguration {
	podSpec := corev1ac.PodSpec().
		WithAffinity(nodeNameAffinity(nodeName)).
		WithAutomountServiceAccountToken(false).
		WithSecurityContext(corev1ac.PodSecurityContext().
			WithRunAsNonRoot(false).
			WithSeccompProfile(corev1ac.SeccompProfile().WithType(corev1.SeccompProfileTypeRuntimeDefault))).
		WithContainers(caddyContainer(opts, port)).
		WithVolumes(caddyVolumes(opts)...).
		WithDNSPolicy(corev1.DNSClusterFirst)
	if opts.UseHostNetwork {
		podSpec = podSpec.WithHostNetwork(true).WithDNSPolicy(corev1.DNSClusterFirstWithHostNet)
	}
	if opts.HostNetworkOverlap {
		podSpec.WithTerminationGracePeriodSeconds(3600).
			WithVolumes(storageVolume(volumeNameDrain, "", "/opt/cmld/caddy/drain"))
	}
	return corev1ac.PodTemplateSpec().WithLabels(ManagedLabels(nodeName)).WithSpec(podSpec)
}

func nodeNameAffinity(nodeName string) *corev1ac.AffinityApplyConfiguration {
	requirement := corev1ac.NodeSelectorRequirement().
		WithKey(metav1.ObjectNameField).
		WithOperator(corev1.NodeSelectorOpIn).
		WithValues(nodeName)
	return corev1ac.Affinity().WithNodeAffinity(corev1ac.NodeAffinity().
		WithRequiredDuringSchedulingIgnoredDuringExecution(corev1ac.NodeSelector().
			WithNodeSelectorTerms(corev1ac.NodeSelectorTerm().WithMatchFields(requirement))))
}

func caddyContainer(opts DeployOptions, port int32) *corev1ac.ContainerApplyConfiguration {
	admin := corev1ac.ContainerPort().WithName("admin").WithContainerPort(port).WithProtocol(corev1.ProtocolTCP)
	livePath, startupAttempts := adminProbePath, int32(30)
	mount := corev1ac.VolumeMount().WithName(volumeNameCaddyConfig).WithReadOnly(true)
	if opts.HostNetworkOverlap {
		livePath, startupAttempts = "/ckic/live", 100
		admin.WithHostPort(port)
		mount.WithMountPath("/etc/caddy")
	} else {
		mount.WithMountPath("/etc/caddy/Caddyfile").WithSubPath(CaddyfileKey)
	}
	container := corev1ac.Container().
		WithName(caddyBinary).
		WithImage(opts.CaddyImage).
		WithImagePullPolicy(opts.ImagePullPolicy).
		WithPorts(admin).
		WithVolumeMounts(
			mount,
			corev1ac.VolumeMount().WithName(volumeNameData).WithMountPath("/data"),
			corev1ac.VolumeMount().WithName(volumeNameConfig).WithMountPath("/config"),
		).
		WithEnv(caddyEnvVars(opts)...).
		WithStartupProbe(adminProbe(opts.CaddyAdminOriginKey, adminProbePath, port, 3, startupAttempts)).
		WithLivenessProbe(adminProbe(opts.CaddyAdminOriginKey, livePath, port, 20, 3)).
		WithReadinessProbe(adminProbe(opts.CaddyAdminOriginKey, readinessProbePath, port, 10, 3)).
		WithSecurityContext(corev1ac.SecurityContext().
			WithAllowPrivilegeEscalation(false).
			WithRunAsNonRoot(false).
			WithCapabilities(corev1ac.Capabilities().WithAdd("NET_ADMIN", "NET_BIND_SERVICE").WithDrop("ALL")).
			WithSeccompProfile(corev1ac.SeccompProfile().WithType(corev1.SeccompProfileTypeRuntimeDefault)))
	if opts.HostNetworkOverlap {
		origin := sha256.Sum256([]byte(adminOrigin(opts.CaddyAdminOriginKey)))
		return container.
			WithCommand(caddyBinary, "run", "--config", "/etc/caddy/Caddyfile", "--adapter", "caddyfile", adminPortFlag, strconv.Itoa(int(port))).
			WithEnv(corev1ac.EnvVar().WithName(drainDirEnv).WithValue(drainDirectory), corev1ac.EnvVar().WithName(adminOriginEnv).WithValue(hex.EncodeToString(origin[:]))).
			WithVolumeMounts(corev1ac.VolumeMount().WithName(volumeNameDrain).WithMountPath(drainDirectory))
	}
	for _, traffic := range trafficPorts {
		listener := corev1ac.ContainerPort().WithName(traffic.name).WithContainerPort(traffic.port).WithProtocol(traffic.protocol)
		if opts.UseHostNetwork {
			listener.WithHostPort(traffic.port)
		}
		container.WithPorts(listener)
	}
	return container
}

func adminProbe(originKey, path string, port, periodSeconds, failureThreshold int32) *corev1ac.ProbeApplyConfiguration {
	get := corev1ac.HTTPGetAction().
		WithPath(path).
		WithPort(intstr.FromInt32(port)).
		WithScheme(corev1.URISchemeHTTP)
	if originKey != "" {
		get = get.WithHTTPHeaders(corev1ac.HTTPHeader().WithName("Origin").WithValue(adminOrigin(originKey)))
	}
	return corev1ac.Probe().
		WithHTTPGet(get).
		WithPeriodSeconds(periodSeconds).
		WithTimeoutSeconds(probeTimeoutSeconds).
		WithFailureThreshold(failureThreshold)
}

func caddyEnvVars(opts DeployOptions) []*corev1ac.EnvVarApplyConfiguration {
	var envVars []*corev1ac.EnvVarApplyConfiguration
	for _, key := range opts.EnvSecretKeys {
		envVars = append(envVars, corev1ac.EnvVar().WithName(key).WithValueFrom(corev1ac.EnvVarSource().
			WithSecretKeyRef(corev1ac.SecretKeySelector().WithName(opts.EnvSecretName).WithKey(key))))
	}
	for _, env := range podFieldEnvVars {
		envVars = append(envVars, corev1ac.EnvVar().WithName(env.name).WithValueFrom(corev1ac.EnvVarSource().
			WithFieldRef(corev1ac.ObjectFieldSelector().WithFieldPath(env.fieldPath))))
	}
	return envVars
}

func caddyVolumes(opts DeployOptions) []*corev1ac.VolumeApplyConfiguration {
	config := corev1ac.ConfigMapVolumeSource().WithName(opts.BootConfigMapName)
	if !opts.HostNetworkOverlap {
		config.WithItems(corev1ac.KeyToPath().WithKey(CaddyfileKey).WithPath(CaddyfileKey))
	}
	return []*corev1ac.VolumeApplyConfiguration{
		corev1ac.Volume().WithName(volumeNameCaddyConfig).WithConfigMap(config),
		storageVolume(volumeNameData, opts.DataVolumePVC, "/opt/cmld/caddy/data"),
		storageVolume(volumeNameConfig, opts.ConfigVolumePVC, "/opt/cmld/caddy/config"),
	}
}

func storageVolume(name, pvcName, hostPath string) *corev1ac.VolumeApplyConfiguration {
	if pvcName != "" {
		return corev1ac.Volume().WithName(name).
			WithPersistentVolumeClaim(corev1ac.PersistentVolumeClaimVolumeSource().WithClaimName(pvcName))
	}
	return corev1ac.Volume().WithName(name).
		WithHostPath(corev1ac.HostPathVolumeSource().WithPath(hostPath).WithType(corev1.HostPathDirectoryOrCreate))
}

func loadBalancerServiceApplyConfig(namespace, nodeName string, externalIPs []string) *corev1ac.ServiceApplyConfiguration {
	ports := make([]*corev1ac.ServicePortApplyConfiguration, 0, len(trafficPorts))
	for _, traffic := range trafficPorts {
		ports = append(ports, corev1ac.ServicePort().
			WithName(traffic.name).
			WithPort(traffic.port).
			WithTargetPort(intstr.FromInt32(traffic.port)).
			WithProtocol(traffic.protocol))
	}
	return corev1ac.Service(loadBalancerServiceName(nodeName), namespace).
		WithLabels(ManagedLabels(nodeName)).
		WithSpec(corev1ac.ServiceSpec().
			WithSelector(ManagedLabels(nodeName)).
			WithType(corev1.ServiceTypeLoadBalancer).
			WithLoadBalancerClass(ciliumNodeLoadBalancerClass).
			WithExternalTrafficPolicy(corev1.ServiceExternalTrafficPolicyLocal).
			WithAllocateLoadBalancerNodePorts(false).
			WithExternalIPs(externalIPs...).
			WithPorts(ports...))
}

func ListDeployments(ctx context.Context, opts DeployOptions) (map[string]*appsv1.Deployment, error) {
	selector := labels.Set{labelApp: labelAppValue, labelCaddyManaged: labelManagedValue}
	list, err := opts.Clientset.AppsV1().Deployments(opts.Namespace).List(ctx, metav1.ListOptions{LabelSelector: selector.String()})
	if err != nil {
		return nil, fmt.Errorf("failed to list Caddy deployments: %w", err)
	}
	deployments := make(map[string]*appsv1.Deployment, len(list.Items))
	for idx := range list.Items {
		deployments[list.Items[idx].Name] = &list.Items[idx]
	}
	return deployments, nil
}

func FindStartedPods(ctx context.Context, opts DeployOptions, nodeName string) ([]Pod, error) {
	pods, err := opts.Clientset.CoreV1().Pods(opts.Namespace).List(ctx, managedListOptions(nodeName))
	if err != nil {
		return nil, fmt.Errorf("failed to list pods for node %s: %w", nodeName, err)
	}
	var started []Pod
	for _, port := range []int32{adminPort, alternateAdminPort} {
		pod := newestStartedPod(pods.Items, port)
		if pod == nil {
			continue
		}
		overlap := SupportsOverlap(&pod.Spec)
		started = append(started, Pod{
			Name:           pod.Name,
			IP:             pod.Status.PodIP,
			ContainerID:    startedCaddyContainerID(pod),
			AdminPort:      port,
			Overlap:        overlap,
			awaitingConfig: overlap && !podReady(pod),
		})
	}
	return started, nil
}

func newestStartedPod(pods []corev1.Pod, port int32) *corev1.Pod {
	var newest *corev1.Pod
	for idx := range pods {
		pod := &pods[idx]
		if !IsActivePod(pod) || pod.Status.PodIP == "" || startedCaddyContainerID(pod) == "" || podAdminPort(&pod.Spec) != port {
			continue
		}
		if newest == nil || pod.CreationTimestamp.After(newest.CreationTimestamp.Time) ||
			pod.CreationTimestamp.Equal(&newest.CreationTimestamp) && pod.Name > newest.Name {
			newest = pod
		}
	}
	return newest
}

func IsActivePod(pod *corev1.Pod) bool {
	return pod.DeletionTimestamp == nil && pod.Status.Phase != corev1.PodFailed && pod.Status.Phase != corev1.PodSucceeded
}

func PodProblem(pod *corev1.Pod) string {
	if pod.Status.Phase == corev1.PodFailed {
		return "pod failed: " + pod.Status.Reason
	}
	for _, condition := range pod.Status.Conditions {
		if condition.Type == corev1.PodScheduled && condition.Status == corev1.ConditionFalse {
			return condition.Reason + ": " + condition.Message
		}
	}
	for _, status := range pod.Status.ContainerStatuses {
		if waiting := status.State.Waiting; waiting != nil && waiting.Reason != "ContainerCreating" {
			return waiting.Reason + ": " + waiting.Message
		}
	}
	return ""
}

func DeploymentProblem(deployment *appsv1.Deployment, now time.Time) string {
	failure := deploymentCondition(deployment, appsv1.DeploymentReplicaFailure)
	progressing := deploymentCondition(deployment, appsv1.DeploymentProgressing)
	available := deploymentCondition(deployment, appsv1.DeploymentAvailable)
	switch {
	case failure.Status == corev1.ConditionTrue:
		return failure.Reason + ": " + failure.Message
	case progressing.Status == corev1.ConditionFalse:
		return progressing.Reason + ": " + progressing.Message
	case available.Status == corev1.ConditionFalse && isPastProgressDeadline(deployment, available, now):
		return available.Reason + ": " + available.Message
	}
	return ""
}

func isPastProgressDeadline(deployment *appsv1.Deployment, available appsv1.DeploymentCondition, now time.Time) bool {
	deadline := deployment.Spec.ProgressDeadlineSeconds
	return deadline != nil && deployment.Status.ObservedGeneration >= deployment.Generation &&
		now.Sub(available.LastTransitionTime.Time) > time.Duration(*deadline)*time.Second
}

func deploymentCondition(deployment *appsv1.Deployment, conditionType appsv1.DeploymentConditionType) appsv1.DeploymentCondition {
	for _, condition := range deployment.Status.Conditions {
		if condition.Type == conditionType {
			return condition
		}
	}
	return appsv1.DeploymentCondition{}
}

func startedCaddyContainerID(pod *corev1.Pod) string {
	for _, status := range pod.Status.ContainerStatuses {
		if status.Name == caddyBinary && status.Started != nil && *status.Started {
			return status.ContainerID
		}
	}
	return ""
}
