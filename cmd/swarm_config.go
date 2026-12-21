package cmd

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"os"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// --- Raw YAML models (as written in the plan file) ---

type durationRangeYAML struct {
	Min string `yaml:"min"`
	Max string `yaml:"max"`
}

type intRangeYAML struct {
	Min int `yaml:"min"`
	Max int `yaml:"max"`
}

type streamGeneratorYAML struct {
	Count           int               `yaml:"count"`
	NamePrefix      string            `yaml:"name_prefix"`
	SubjectTemplate string            `yaml:"subject_template"`
	Retentions      []string          `yaml:"retentions"`
	MaxAge          durationRangeYAML `yaml:"max_age"`
	ChaosDeleteProb float64           `yaml:"chaos_delete_prob"`
	ChaosPurgeProb  float64           `yaml:"chaos_purge_prob"`
}

type pubPoolYAML struct {
	Role           string            `yaml:"role"`
	TargetPoolSize int               `yaml:"target_pool_size"`
	SpawnInterval  string            `yaml:"spawn_interval"`
	TTL            durationRangeYAML `yaml:"ttl"`
	Publish        struct {
		Interval      string   `yaml:"interval"`
		SectorRange   [2]int   `yaml:"sector_range"`
		EventTypes    []string `yaml:"event_types"`
		RogueCoreProb float64  `yaml:"rogue_core_prob"`
	} `yaml:"publish"`
}

type subPoolYAML struct {
	Role           string            `yaml:"role"`
	TargetPoolSize int               `yaml:"target_pool_size"`
	SpawnInterval  string            `yaml:"spawn_interval"`
	TTL            durationRangeYAML `yaml:"ttl"`
	Consume        struct {
		StreamsPerWorker intRangeYAML      `yaml:"streams_per_worker"`
		SectorRange      [2]int            `yaml:"sector_range"`
		WorkDuration     durationRangeYAML `yaml:"work_duration"`
		FailureProb      float64           `yaml:"failure_probability"`
	} `yaml:"consume"`
}

type swarmPlanYAML struct {
	Simulation struct {
		Name     string `yaml:"name"`
		Duration string `yaml:"duration"`
		NatsURL  string `yaml:"nats_url"`
	} `yaml:"simulation"`
	StreamGen   streamGeneratorYAML `yaml:"stream_generator"`
	Publishers  []pubPoolYAML       `yaml:"publishers"`
	Subscribers []subPoolYAML       `yaml:"subscribers"`
}

// --- Normalized plan (durations parsed once, values validated) ---

type swarmPlan struct {
	Name     string
	Duration time.Duration
	NatsURL  string

	Streams     streamGeneratorConfig
	Publishers  []pubPoolConfig
	Subscribers []subPoolConfig
}

type streamGeneratorConfig struct {
	Count           int
	NamePrefix      string
	SubjectTemplate string
	Retentions      []string
	MaxAgeMin       time.Duration
	MaxAgeMax       time.Duration
	ChaosDeleteProb float64
	ChaosPurgeProb  float64
}

type pubPoolConfig struct {
	Role            string
	TargetPoolSize  int
	SpawnInterval   time.Duration
	TTLMin, TTLMax  time.Duration
	PublishInterval time.Duration
	SectorMin       int
	SectorMax       int
	EventTypes      []string
	RogueCoreProb   float64
}

type subPoolConfig struct {
	Role                string
	TargetPoolSize      int
	SpawnInterval       time.Duration
	TTLMin, TTLMax      time.Duration
	StreamsPerWorkerMin int
	StreamsPerWorkerMax int
	SectorMin           int
	SectorMax           int
	WorkMin, WorkMax    time.Duration
	FailureProb         float64
}

const maxSwarmStreams = 1000
const rogueSubjectPrefix = "rogue.untracked."
const rogueSubjectCount = 999

// loadSwarmPlan reads, strictly decodes, and validates a plan file.
func loadSwarmPlan(path string) (swarmPlan, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return swarmPlan{}, fmt.Errorf("read plan %s: %w", path, err)
	}
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	dec.KnownFields(true)
	var y swarmPlanYAML
	if err := dec.Decode(&y); err != nil {
		return swarmPlan{}, fmt.Errorf("parse plan %s: %w", path, err)
	}
	// Reject trailing documents/content after the plan.
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		if err == nil {
			return swarmPlan{}, fmt.Errorf("parse plan %s: multiple YAML documents", path)
		}
		return swarmPlan{}, fmt.Errorf("parse plan %s: %w", path, err)
	}
	return normalizeSwarmPlan(y)
}

func parseDurationField(s, field string) (time.Duration, error) {
	if strings.TrimSpace(s) == "" {
		return 0, nil
	}
	d, err := time.ParseDuration(s)
	if err != nil {
		return 0, fmt.Errorf("%s: parse %q: %w", field, s, err)
	}
	return d, nil
}

func parseDurationRange(r durationRangeYAML, field string) (time.Duration, time.Duration, error) {
	min, err := parseDurationField(r.Min, field+".min")
	if err != nil {
		return 0, 0, err
	}
	max, err := parseDurationField(r.Max, field+".max")
	if err != nil {
		return 0, 0, err
	}
	if min < 0 || max < 0 {
		return 0, 0, fmt.Errorf("%s: durations must be >= 0, got min=%s max=%s", field, min, max)
	}
	if max < min {
		return 0, 0, fmt.Errorf("%s: max (%s) must be >= min (%s)", field, max, min)
	}
	return min, max, nil
}

func checkProb(p float64, field string) error {
	if math.IsNaN(p) || math.IsInf(p, 0) {
		return fmt.Errorf("%s: probability must be finite, got %v", field, p)
	}
	if p < 0 || p > 1 {
		return fmt.Errorf("%s: probability must be in [0, 1], got %v", field, p)
	}
	return nil
}

func rogueCoreSubject(index int) string {
	return fmt.Sprintf("%s%d", rogueSubjectPrefix, index)
}

func validateRogueSubjectIsolation(subjects []string) error {
	for i := 0; i < rogueSubjectCount; i++ {
		rogueSubject := rogueCoreSubject(i)
		for _, pattern := range subjects {
			if subjectCoveredBy(pattern, rogueSubject) {
				return fmt.Errorf("stream subject %q captures rogue core subject %q", pattern, rogueSubject)
			}
		}
	}
	return nil
}

func hasRogueCorePublishers(publishers []pubPoolConfig) bool {
	for _, publisher := range publishers {
		if publisher.RogueCoreProb > 0 {
			return true
		}
	}
	return false
}

func streamNameFor(prefix string, idx int) string {
	return fmt.Sprintf("%s%02d", prefix, idx)
}

func streamSubjectFor(template string, idx int) string {
	return fmt.Sprintf(template, idx)
}

// validateSubjectTemplate ensures the template contains exactly one
// %d-style verb (%% is an escaped percent).
func validateSubjectTemplate(template string) error {
	verbs := 0
	for i := 0; i < len(template); i++ {
		if template[i] != '%' {
			continue
		}
		if i+1 < len(template) && template[i+1] == '%' {
			i++
			continue
		}
		j := i + 1
		for j < len(template) && template[j] >= '0' && template[j] <= '9' {
			j++
		}
		if j >= len(template) || template[j] != 'd' {
			return fmt.Errorf("subject_template %q: unsupported format verb at %q, want a single %%d", template, template[i:])
		}
		verbs++
		i = j
	}
	if verbs != 1 {
		return fmt.Errorf("subject_template %q: must contain exactly one %%d verb, found %d", template, verbs)
	}
	return nil
}

func normalizeSwarmPlan(y swarmPlanYAML) (swarmPlan, error) {
	var plan swarmPlan
	plan.Name = strings.TrimSpace(y.Simulation.Name)
	plan.NatsURL = strings.TrimSpace(y.Simulation.NatsURL)

	dur, err := parseDurationField(y.Simulation.Duration, "simulation.duration")
	if err != nil {
		return swarmPlan{}, err
	}
	if dur < 0 {
		return swarmPlan{}, fmt.Errorf("simulation.duration: must be >= 0, got %s", dur)
	}
	if dur == 0 {
		dur = 5 * time.Minute
	}
	plan.Duration = dur

	gen := y.StreamGen
	if gen.Count < 1 || gen.Count > maxSwarmStreams {
		return swarmPlan{}, fmt.Errorf("stream_generator.count: must be in [1, %d], got %d", maxSwarmStreams, gen.Count)
	}
	if err := validateStreamName(streamNameFor(gen.NamePrefix, 1)); err != nil {
		return swarmPlan{}, fmt.Errorf("stream_generator.name_prefix %q: %w", gen.NamePrefix, err)
	}
	if err := validateStreamName(streamNameFor(gen.NamePrefix, gen.Count)); err != nil {
		return swarmPlan{}, fmt.Errorf("stream_generator.name_prefix %q: %w", gen.NamePrefix, err)
	}
	if err := validateSubjectTemplate(gen.SubjectTemplate); err != nil {
		return swarmPlan{}, fmt.Errorf("stream_generator.%w", err)
	}
	for _, idx := range []int{1, gen.Count} {
		if err := validateSubscribeSubject(streamSubjectFor(gen.SubjectTemplate, idx)); err != nil {
			return swarmPlan{}, fmt.Errorf("stream_generator.subject_template %q (sector %d): %w", gen.SubjectTemplate, idx, err)
		}
	}
	if len(gen.Retentions) == 0 {
		return swarmPlan{}, fmt.Errorf("stream_generator.retentions: must not be empty")
	}
	retentions := make([]string, 0, len(gen.Retentions))
	for _, r := range gen.Retentions {
		switch strings.ToLower(strings.TrimSpace(r)) {
		case "limits":
			retentions = append(retentions, "limits")
		case "workqueue":
			retentions = append(retentions, "workqueue")
		case "interest":
			retentions = append(retentions, "interest")
		default:
			return swarmPlan{}, fmt.Errorf("stream_generator.retentions: invalid retention %q, want limits, workqueue, or interest", r)
		}
	}
	maxAgeMin, maxAgeMax, err := parseDurationRange(gen.MaxAge, "stream_generator.max_age")
	if err != nil {
		return swarmPlan{}, err
	}
	if err := checkProb(gen.ChaosDeleteProb, "stream_generator.chaos_delete_prob"); err != nil {
		return swarmPlan{}, err
	}
	if err := checkProb(gen.ChaosPurgeProb, "stream_generator.chaos_purge_prob"); err != nil {
		return swarmPlan{}, err
	}
	if gen.ChaosDeleteProb+gen.ChaosPurgeProb > 1 {
		return swarmPlan{}, fmt.Errorf("stream_generator: chaos_delete_prob + chaos_purge_prob must be <= 1, got %v + %v", gen.ChaosDeleteProb, gen.ChaosPurgeProb)
	}
	plan.Streams = streamGeneratorConfig{
		Count: gen.Count, NamePrefix: gen.NamePrefix, SubjectTemplate: gen.SubjectTemplate,
		Retentions: retentions, MaxAgeMin: maxAgeMin, MaxAgeMax: maxAgeMax,
		ChaosDeleteProb: gen.ChaosDeleteProb, ChaosPurgeProb: gen.ChaosPurgeProb,
	}

	if len(y.Publishers) == 0 && len(y.Subscribers) == 0 {
		return swarmPlan{}, fmt.Errorf("plan must define at least one publisher or subscriber pool")
	}

	for i, p := range y.Publishers {
		field := fmt.Sprintf("publishers[%d]", i)
		if strings.TrimSpace(p.Role) == "" {
			return swarmPlan{}, fmt.Errorf("%s.role: must not be empty", field)
		}
		if p.TargetPoolSize < 0 {
			return swarmPlan{}, fmt.Errorf("%s.target_pool_size: must be >= 0, got %d", field, p.TargetPoolSize)
		}
		spawn, err := parseDurationField(p.SpawnInterval, field+".spawn_interval")
		if err != nil {
			return swarmPlan{}, err
		}
		if spawn <= 0 {
			return swarmPlan{}, fmt.Errorf("%s.spawn_interval: must be > 0, got %q", field, p.SpawnInterval)
		}
		ttlMin, ttlMax, err := parseDurationRange(p.TTL, field+".ttl")
		if err != nil {
			return swarmPlan{}, err
		}
		if ttlMax <= 0 {
			return swarmPlan{}, fmt.Errorf("%s.ttl.max: must be > 0", field)
		}
		interval, err := parseDurationField(p.Publish.Interval, field+".publish.interval")
		if err != nil {
			return swarmPlan{}, err
		}
		if interval <= 0 {
			return swarmPlan{}, fmt.Errorf("%s.publish.interval: must be > 0, got %q", field, p.Publish.Interval)
		}
		if err := validateSectorRange(p.Publish.SectorRange, gen.Count, field+".publish.sector_range"); err != nil {
			return swarmPlan{}, err
		}
		if len(p.Publish.EventTypes) == 0 {
			return swarmPlan{}, fmt.Errorf("%s.publish.event_types: must not be empty", field)
		}
		for _, ev := range p.Publish.EventTypes {
			if err := validatePublishSubject(ev); err != nil {
				return swarmPlan{}, fmt.Errorf("%s.publish.event_types: %w", field, err)
			}
		}
		if err := checkProb(p.Publish.RogueCoreProb, field+".publish.rogue_core_prob"); err != nil {
			return swarmPlan{}, err
		}
		plan.Publishers = append(plan.Publishers, pubPoolConfig{
			Role: p.Role, TargetPoolSize: p.TargetPoolSize, SpawnInterval: spawn,
			TTLMin: ttlMin, TTLMax: ttlMax, PublishInterval: interval,
			SectorMin: p.Publish.SectorRange[0], SectorMax: p.Publish.SectorRange[1],
			EventTypes: p.Publish.EventTypes, RogueCoreProb: p.Publish.RogueCoreProb,
		})
	}

	for i, s := range y.Subscribers {
		field := fmt.Sprintf("subscribers[%d]", i)
		if strings.TrimSpace(s.Role) == "" {
			return swarmPlan{}, fmt.Errorf("%s.role: must not be empty", field)
		}
		if s.TargetPoolSize < 0 {
			return swarmPlan{}, fmt.Errorf("%s.target_pool_size: must be >= 0, got %d", field, s.TargetPoolSize)
		}
		spawn, err := parseDurationField(s.SpawnInterval, field+".spawn_interval")
		if err != nil {
			return swarmPlan{}, err
		}
		if spawn <= 0 {
			return swarmPlan{}, fmt.Errorf("%s.spawn_interval: must be > 0, got %q", field, s.SpawnInterval)
		}
		ttlMin, ttlMax, err := parseDurationRange(s.TTL, field+".ttl")
		if err != nil {
			return swarmPlan{}, err
		}
		if ttlMax <= 0 {
			return swarmPlan{}, fmt.Errorf("%s.ttl.max: must be > 0", field)
		}
		spw := s.Consume.StreamsPerWorker
		if spw.Min < 1 || spw.Max < spw.Min {
			return swarmPlan{}, fmt.Errorf("%s.consume.streams_per_worker: must have 1 <= min <= max, got {%d, %d}", field, spw.Min, spw.Max)
		}
		if spw.Max > gen.Count {
			return swarmPlan{}, fmt.Errorf("%s.consume.streams_per_worker.max: %d exceeds stream_generator.count %d", field, spw.Max, gen.Count)
		}
		if err := validateSectorRange(s.Consume.SectorRange, gen.Count, field+".consume.sector_range"); err != nil {
			return swarmPlan{}, err
		}
		workMin, workMax, err := parseDurationRange(s.Consume.WorkDuration, field+".consume.work_duration")
		if err != nil {
			return swarmPlan{}, err
		}
		if err := checkProb(s.Consume.FailureProb, field+".consume.failure_probability"); err != nil {
			return swarmPlan{}, err
		}
		plan.Subscribers = append(plan.Subscribers, subPoolConfig{
			Role: s.Role, TargetPoolSize: s.TargetPoolSize, SpawnInterval: spawn,
			TTLMin: ttlMin, TTLMax: ttlMax,
			StreamsPerWorkerMin: spw.Min, StreamsPerWorkerMax: spw.Max,
			SectorMin: s.Consume.SectorRange[0], SectorMax: s.Consume.SectorRange[1],
			WorkMin: workMin, WorkMax: workMax, FailureProb: s.Consume.FailureProb,
		})
	}

	if hasRogueCorePublishers(plan.Publishers) {
		for i := 1; i <= gen.Count; i++ {
			if err := validateRogueSubjectIsolation([]string{streamSubjectFor(gen.SubjectTemplate, i)}); err != nil {
				return swarmPlan{}, fmt.Errorf("stream_generator.subject_template (sector %d): %w", i, err)
			}
		}
	}

	return plan, nil
}

func validateSectorRange(r [2]int, streamCount int, field string) error {
	if r[0] < 1 || r[1] < r[0] {
		return fmt.Errorf("%s: must have 1 <= min <= max, got %v", field, r)
	}
	if r[1] > streamCount {
		return fmt.Errorf("%s: max %d exceeds stream_generator.count %d", field, r[1], streamCount)
	}
	return nil
}

// --- Random helpers (per-goroutine *rand.Rand from rand/v2) ---

func randomDuration(rng *rand.Rand, min, max time.Duration) time.Duration {
	if max <= min {
		return min
	}
	return min + time.Duration(rng.Int64N(int64(max-min)))
}

func randomInt(rng *rand.Rand, min, max int) int {
	if max <= min {
		return min
	}
	return min + rng.IntN(max-min+1)
}
