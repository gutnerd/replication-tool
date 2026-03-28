package ui

import (
	"context"
	"fmt"
	"strings"
	"time"

	"replication-debugger/internal/config"
	"replication-debugger/internal/db"
	"replication-debugger/internal/logs"

	tea "github.com/charmbracelet/bubbletea"
	"github.com/charmbracelet/lipgloss"
)

const (
	logPhaseNone = iota
	logPhaseMenuTarget
	logPhaseMenuBackend
	logPhaseDocker
	logPhaseDockerSubBoth
	logPhaseDockerPubBoth
	logPhaseK8sPod
	logPhaseK8sNs
	logPhaseK8sContainer
)

type refreshMsg struct {
	lag   []db.LagRow
	table db.TableData
	err   error
}

type detailMsg struct {
	d       db.SubscriptionDetail
	subname string
	err     error
}

type restartMsg struct {
	err error
}

type refreshPublicationMsg struct {
	err error
}

type disableSubscriptionMsg struct {
	err error
}

type slotNoneMsg struct {
	err error
}

type setSlotNameMsg struct {
	err error
}

type advanceMsg struct {
	err error
}

type dropSlotMsg struct {
	err error
}

type createSlotMsg struct {
	err error
}

type logsCmdMsg struct {
	dual                  bool
	lines                 []string
	err                   error
	title                 string
	leftTitle, rightTitle string
	leftLines, rightLines []string
	leftErr, rightErr     error
}

type Model struct {
	cfg    *config.App
	envIdx int
	w, h   int

	lag    []db.LagRow
	table  db.TableData
	cur    int
	scroll int

	detail           bool
	detailTitle      string
	detailSubLines   []string
	detailPubLines   []string
	detailSubname    string
	detailSubEnabled bool

	slotNoneConfirm bool

	slotSetPrompt bool
	slotNameInput string

	advancePrompt           bool
	advanceLSNInput         string
	detailReplicationOrigin string
	detailPrimarySlotName   string

	slotDeleteConfirm bool
	slotCreatePrompt  bool
	slotCreateInput   string

	logPhase        int
	logTarget       string // "sub" | "pub" | "both"
	logBuf          string
	logDockerSub    string
	logDockerPub    string
	logK8sPod       string
	logK8sNS        string
	logK8sContainer string
	logK8sBothSide  string // "sub" | "pub" when fetching both k8s
	logK8sSubPod    string
	logK8sSubNs     string
	logK8sSubCt     string
	logK8sPubPod    string
	logK8sPubNs     string
	logK8sPubCt     string

	logsView       bool
	logDual        bool
	logLines       []string
	logLinesLeft   []string
	logLinesRight  []string
	logScroll      int
	logScrollLeft  int
	logScrollRight int
	logScrollPane  int // 0=left (subscriber) 1=right (publisher)
	logTitle       string
	logTitleLeft   string
	logTitleRight  string

	err error
}

func New(cfg *config.App) Model {
	return Model{cfg: cfg, w: 80, h: 24}
}

func (m Model) Init() tea.Cmd {
	return m.refresh()
}

func (m Model) refresh() tea.Cmd {
	return func() tea.Msg {
		ctx := context.Background()
		lag, err := db.FetchAllLag(ctx, m.cfg.Environments)
		if err != nil {
			return refreshMsg{err: err}
		}
		if len(m.cfg.Environments) == 0 {
			return refreshMsg{lag: lag, table: db.TableData{}}
		}
		sub := m.cfg.Environments[m.envIdx].Subscriber
		tab, err := db.FetchPgStatSubscription(ctx, sub)
		if err != nil {
			return refreshMsg{err: err}
		}
		return refreshMsg{lag: lag, table: tab}
	}
}

func (m Model) openDetail() tea.Cmd {
	if len(m.table.Rows) == 0 || m.cur < 0 || m.cur >= len(m.table.Rows) {
		return nil
	}
	if n := db.SubnameAt(m.table, m.cur); n == "" {
		return nil
	}
	env := m.cfg.Environments[m.envIdx]
	name := db.SubnameAt(m.table, m.cur)
	return func() tea.Msg {
		ctx := context.Background()
		d, err := db.FetchSubscriptionDetail(ctx, env.Subscriber, env.Primary, name)
		if err != nil {
			return detailMsg{err: err, subname: name}
		}
		return detailMsg{d: d, subname: name}
	}
}

func (m Model) refetchDetail() tea.Cmd {
	if m.detailSubname == "" || len(m.cfg.Environments) == 0 {
		return nil
	}
	env := m.cfg.Environments[m.envIdx]
	name := m.detailSubname
	return func() tea.Msg {
		ctx := context.Background()
		d, err := db.FetchSubscriptionDetail(ctx, env.Subscriber, env.Primary, name)
		if err != nil {
			return detailMsg{err: err, subname: name}
		}
		return detailMsg{d: d, subname: name}
	}
}

func (m Model) restartSubscription() tea.Cmd {
	if m.detailSubname == "" || len(m.cfg.Environments) == 0 {
		return nil
	}
	sub := m.cfg.Environments[m.envIdx].Subscriber
	name := m.detailSubname
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		if err := db.RestartSubscription(ctx, sub, name); err != nil {
			return restartMsg{err: err}
		}
		return restartMsg{}
	}
}

func (m Model) refreshPublication() tea.Cmd {
	if m.detailSubname == "" || len(m.cfg.Environments) == 0 {
		return nil
	}
	sub := m.cfg.Environments[m.envIdx].Subscriber
	name := m.detailSubname
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
		defer cancel()
		if err := db.RefreshPublication(ctx, sub, name); err != nil {
			return refreshPublicationMsg{err: err}
		}
		return refreshPublicationMsg{}
	}
}

func (m Model) disableSubscription() tea.Cmd {
	if m.detailSubname == "" || len(m.cfg.Environments) == 0 {
		return nil
	}
	sub := m.cfg.Environments[m.envIdx].Subscriber
	name := m.detailSubname
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		if err := db.DisableSubscription(ctx, sub, name); err != nil {
			return disableSubscriptionMsg{err: err}
		}
		return disableSubscriptionMsg{}
	}
}

func (m Model) setSlotNoneRun() tea.Cmd {
	if m.detailSubname == "" || len(m.cfg.Environments) == 0 {
		return nil
	}
	sub := m.cfg.Environments[m.envIdx].Subscriber
	name := m.detailSubname
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		if err := db.SetSubscriptionSlotNone(ctx, sub, name); err != nil {
			return slotNoneMsg{err: err}
		}
		return slotNoneMsg{}
	}
}

func (m Model) setSlotNameRun() tea.Cmd {
	slot := strings.TrimSpace(m.slotNameInput)
	if slot == "" || m.detailSubname == "" || len(m.cfg.Environments) == 0 {
		return nil
	}
	sub := m.cfg.Environments[m.envIdx].Subscriber
	name := m.detailSubname
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		if err := db.SetSubscriptionSlotName(ctx, sub, name, slot); err != nil {
			return setSlotNameMsg{err: err}
		}
		return setSlotNameMsg{}
	}
}

func (m Model) dropPublisherSlotRun() tea.Cmd {
	if strings.TrimSpace(m.detailPrimarySlotName) == "" || len(m.cfg.Environments) == 0 {
		return nil
	}
	primary := m.cfg.Environments[m.envIdx].Primary
	slot := strings.TrimSpace(m.detailPrimarySlotName)
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		if err := db.DropReplicationSlot(ctx, primary, slot); err != nil {
			return dropSlotMsg{err: err}
		}
		return dropSlotMsg{}
	}
}

func (m Model) createPublisherSlotRun() tea.Cmd {
	name := strings.TrimSpace(m.slotCreateInput)
	if name == "" || len(m.cfg.Environments) == 0 {
		return nil
	}
	primary := m.cfg.Environments[m.envIdx].Primary
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		if err := db.CreateLogicalReplicationSlot(ctx, primary, name); err != nil {
			return createSlotMsg{err: err}
		}
		return createSlotMsg{}
	}
}

func (m Model) advanceOriginRun() tea.Cmd {
	lsn := strings.TrimSpace(m.advanceLSNInput)
	if lsn == "" || m.detailReplicationOrigin == "" || len(m.cfg.Environments) == 0 {
		return nil
	}
	sub := m.cfg.Environments[m.envIdx].Subscriber
	origin := m.detailReplicationOrigin
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		if err := db.AdvanceReplicationOrigin(ctx, sub, origin, lsn); err != nil {
			return advanceMsg{err: err}
		}
		return advanceMsg{}
	}
}

func (m Model) fetchDockerLogs() tea.Cmd {
	name := strings.TrimSpace(m.logBuf)
	side := m.logTarget
	envName := ""
	if len(m.cfg.Environments) > 0 {
		envName = m.cfg.Environments[m.envIdx].Name
	}
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
		defer cancel()
		lines, err := logs.DockerLogs(ctx, name)
		var title string
		switch side {
		case "sub":
			title = fmt.Sprintf("Docker (%s subscriber)", envName)
		case "pub":
			title = fmt.Sprintf("Docker (%s publisher)", envName)
		default:
			title = "Docker logs"
		}
		return logsCmdMsg{dual: false, lines: lines, err: err, title: title}
	}
}

func (m Model) fetchDockerLogsDual() tea.Cmd {
	sub := strings.TrimSpace(m.logDockerSub)
	pub := strings.TrimSpace(m.logDockerPub)
	envName := ""
	if len(m.cfg.Environments) > 0 {
		envName = m.cfg.Environments[m.envIdx].Name
	}
	lt := fmt.Sprintf("Docker (%s subscriber)", envName)
	rt := fmt.Sprintf("Docker (%s publisher)", envName)
	if envName == "" {
		lt, rt = "Docker (subscriber)", "Docker (publisher)"
	}
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
		defer cancel()
		linesL, errL := logs.DockerLogs(ctx, sub)
		linesR, errR := logs.DockerLogs(ctx, pub)
		return logsCmdMsg{dual: true, leftTitle: lt, rightTitle: rt, leftLines: linesL, rightLines: linesR, leftErr: errL, rightErr: errR}
	}
}

func (m Model) fetchKubectlLogs() tea.Cmd {
	pod := strings.TrimSpace(m.logK8sPod)
	ns := strings.TrimSpace(m.logK8sNS)
	ct := strings.TrimSpace(m.logK8sContainer)
	side := m.logTarget
	envName := ""
	if len(m.cfg.Environments) > 0 {
		envName = m.cfg.Environments[m.envIdx].Name
	}
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
		defer cancel()
		lines, err := logs.KubectlLogs(ctx, ns, pod, ct)
		var title string
		switch side {
		case "sub":
			title = fmt.Sprintf("kubectl (%s subscriber)", envName)
		case "pub":
			title = fmt.Sprintf("kubectl (%s publisher)", envName)
		default:
			title = "kubectl logs"
		}
		if envName == "" {
			if side == "sub" {
				title = "kubectl (subscriber)"
			} else if side == "pub" {
				title = "kubectl (publisher)"
			}
		}
		return logsCmdMsg{dual: false, lines: lines, err: err, title: title}
	}
}

func (m Model) fetchKubectlLogsDual() tea.Cmd {
	sub := strings.TrimSpace(m.logK8sSubPod)
	nsS := strings.TrimSpace(m.logK8sSubNs)
	ctS := strings.TrimSpace(m.logK8sSubCt)
	pub := strings.TrimSpace(m.logK8sPubPod)
	nsP := strings.TrimSpace(m.logK8sPubNs)
	ctP := strings.TrimSpace(m.logK8sPubCt)
	envName := ""
	if len(m.cfg.Environments) > 0 {
		envName = m.cfg.Environments[m.envIdx].Name
	}
	lt := fmt.Sprintf("kubectl (%s subscriber)", envName)
	rt := fmt.Sprintf("kubectl (%s publisher)", envName)
	if envName == "" {
		lt, rt = "kubectl (subscriber)", "kubectl (publisher)"
	}
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
		defer cancel()
		linesL, errL := logs.KubectlLogs(ctx, nsS, sub, ctS)
		linesR, errR := logs.KubectlLogs(ctx, nsP, pub, ctP)
		return logsCmdMsg{dual: true, leftTitle: lt, rightTitle: rt, leftLines: linesL, rightLines: linesR, leftErr: errL, rightErr: errR}
	}
}

func (m Model) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	switch msg := msg.(type) {
	case tea.WindowSizeMsg:
		m.w = msg.Width
		m.h = msg.Height
		return m, nil

	case logsCmdMsg:
		m.logPhase = logPhaseNone
		m.logBuf = ""
		m.logTarget = ""
		m.logDockerSub = ""
		m.logDockerPub = ""
		m.logK8sPod = ""
		m.logK8sNS = ""
		m.logK8sContainer = ""
		m.logK8sBothSide = ""
		m.logK8sSubPod = ""
		m.logK8sSubNs = ""
		m.logK8sSubCt = ""
		m.logK8sPubPod = ""
		m.logK8sPubNs = ""
		m.logK8sPubCt = ""
		if msg.dual {
			m.logDual = true
			m.logLines = nil
			m.logLinesLeft = msg.leftLines
			m.logLinesRight = msg.rightLines
			m.logTitleLeft = msg.leftTitle
			m.logTitleRight = msg.rightTitle
			m.logScrollLeft = 0
			m.logScrollRight = 0
			m.logScrollPane = 0
			m.logsView = true
			if msg.leftErr != nil && len(msg.leftLines) == 0 && msg.rightErr != nil && len(msg.rightLines) == 0 {
				m.err = fmt.Errorf("subscriber: %v\npublisher: %v", msg.leftErr, msg.rightErr)
				return m, nil
			}
			if msg.leftErr != nil && msg.rightErr != nil {
				m.err = fmt.Errorf("subscriber: %v\npublisher: %v", msg.leftErr, msg.rightErr)
			} else if msg.leftErr != nil {
				m.err = msg.leftErr
			} else if msg.rightErr != nil {
				m.err = msg.rightErr
			} else {
				m.err = nil
			}
			return m, nil
		}
		m.logDual = false
		m.logLinesLeft = nil
		m.logLinesRight = nil
		if msg.err != nil && len(msg.lines) == 0 {
			m.err = msg.err
			return m, nil
		}
		m.logTitle = msg.title
		m.logLines = msg.lines
		m.logScroll = 0
		m.logsView = true
		if msg.err != nil {
			m.err = msg.err
		} else {
			m.err = nil
		}
		return m, nil

	case refreshMsg:
		if msg.err != nil {
			m.err = msg.err
			return m, nil
		}
		m.err = nil
		m.lag = msg.lag
		m.table = msg.table
		if m.cur >= len(m.table.Rows) {
			m.cur = len(m.table.Rows) - 1
		}
		if m.cur < 0 {
			m.cur = 0
		}
		m.clampScroll()
		return m, nil

	case detailMsg:
		if msg.err != nil {
			m.err = msg.err
			return m, nil
		}
		m.err = nil
		m.detail = true
		m.detailTitle = msg.d.Title
		m.detailSubLines = msg.d.SubscriberLines
		m.detailPubLines = msg.d.PublisherLines
		m.detailSubname = msg.subname
		m.detailSubEnabled = msg.d.SubEnabled
		m.detailReplicationOrigin = msg.d.ReplicationOriginName
		m.detailPrimarySlotName = msg.d.PrimarySlotName
		m.slotNoneConfirm = false
		m.slotSetPrompt = false
		m.slotNameInput = ""
		m.advancePrompt = false
		m.advanceLSNInput = ""
		m.slotDeleteConfirm = false
		m.slotCreatePrompt = false
		m.slotCreateInput = ""
		m.logPhase = logPhaseNone
		m.logBuf = ""
		m.logTarget = ""
		m.logDockerSub = ""
		m.logDockerPub = ""
		m.logK8sPod = ""
		m.logK8sNS = ""
		m.logK8sContainer = ""
		m.logK8sBothSide = ""
		m.logK8sSubPod = ""
		m.logK8sSubNs = ""
		m.logK8sSubCt = ""
		m.logK8sPubPod = ""
		m.logK8sPubNs = ""
		m.logK8sPubCt = ""
		m.logsView = false
		m.logDual = false
		m.logLines = nil
		m.logLinesLeft = nil
		m.logLinesRight = nil
		m.logScroll = 0
		m.logScrollLeft = 0
		m.logScrollRight = 0
		m.logScrollPane = 0
		return m, nil

	case dropSlotMsg:
		m.slotDeleteConfirm = false
		if msg.err != nil {
			m.err = msg.err
			return m, nil
		}
		m.err = nil
		return m, m.refetchDetail()

	case createSlotMsg:
		if msg.err != nil {
			m.err = msg.err
			return m, nil
		}
		m.err = nil
		m.slotCreatePrompt = false
		m.slotCreateInput = ""
		return m, m.refetchDetail()

	case advanceMsg:
		if msg.err != nil {
			m.err = msg.err
			return m, nil
		}
		m.err = nil
		m.advancePrompt = false
		m.advanceLSNInput = ""
		return m, m.refetchDetail()

	case setSlotNameMsg:
		if msg.err != nil {
			m.err = msg.err
			return m, nil
		}
		m.err = nil
		m.slotSetPrompt = false
		m.slotNameInput = ""
		return m, m.refetchDetail()

	case slotNoneMsg:
		m.slotNoneConfirm = false
		if msg.err != nil {
			m.err = msg.err
			return m, nil
		}
		m.err = nil
		return m, m.refetchDetail()

	case restartMsg:
		if msg.err != nil {
			m.err = msg.err
			return m, nil
		}
		m.err = nil
		return m, m.refetchDetail()

	case refreshPublicationMsg:
		if msg.err != nil {
			m.err = msg.err
			return m, nil
		}
		m.err = nil
		return m, m.refetchDetail()

	case disableSubscriptionMsg:
		if msg.err != nil {
			m.err = msg.err
			return m, nil
		}
		m.err = nil
		return m, m.refetchDetail()

	case tea.KeyMsg:
		if m.logsView {
			if m.logDual {
				vis := m.logViewerVisibleLinesDual()
				scrollDual := func(delta int) {
					if m.logScrollPane == 0 {
						m.logScrollLeft += delta
						if m.logScrollLeft < 0 {
							m.logScrollLeft = 0
						}
						maxL := len(m.logLinesLeft) - vis
						if maxL < 0 {
							maxL = 0
						}
						if m.logScrollLeft > maxL {
							m.logScrollLeft = maxL
						}
					} else {
						m.logScrollRight += delta
						if m.logScrollRight < 0 {
							m.logScrollRight = 0
						}
						maxR := len(m.logLinesRight) - vis
						if maxR < 0 {
							maxR = 0
						}
						if m.logScrollRight > maxR {
							m.logScrollRight = maxR
						}
					}
				}
				switch msg.String() {
				case "esc":
					m.logsView = false
					m.logDual = false
					m.logLines = nil
					m.logLinesLeft = nil
					m.logLinesRight = nil
					m.err = nil
					m.logScroll = 0
					m.logScrollLeft = 0
					m.logScrollRight = 0
					m.logScrollPane = 0
					return m, nil
				case "q", "ctrl+c":
					return m, tea.Quit
				case "tab":
					m.logScrollPane = 1 - m.logScrollPane
					return m, nil
				case "up", "k":
					scrollDual(-1)
					return m, nil
				case "down", "j":
					scrollDual(1)
					return m, nil
				case "pgup":
					scrollDual(-vis)
					return m, nil
				case "pgdown":
					scrollDual(vis)
					return m, nil
				case "home", "g":
					if m.logScrollPane == 0 {
						m.logScrollLeft = 0
					} else {
						m.logScrollRight = 0
					}
					return m, nil
				case "end", "G":
					if m.logScrollPane == 0 {
						maxL := len(m.logLinesLeft) - vis
						if maxL < 0 {
							maxL = 0
						}
						m.logScrollLeft = maxL
					} else {
						maxR := len(m.logLinesRight) - vis
						if maxR < 0 {
							maxR = 0
						}
						m.logScrollRight = maxR
					}
					return m, nil
				}
				return m, nil
			}
			switch msg.String() {
			case "esc":
				m.logsView = false
				m.logLines = nil
				m.err = nil
				m.logScroll = 0
				return m, nil
			case "q", "ctrl+c":
				return m, tea.Quit
			case "up", "k":
				if m.logScroll > 0 {
					m.logScroll--
				}
				return m, nil
			case "down", "j":
				vis := m.logViewerVisibleLines()
				max := len(m.logLines) - vis
				if max < 0 {
					max = 0
				}
				if m.logScroll < max {
					m.logScroll++
				}
				return m, nil
			case "pgup":
				vis := m.logViewerVisibleLines()
				m.logScroll -= vis
				if m.logScroll < 0 {
					m.logScroll = 0
				}
				return m, nil
			case "pgdown":
				vis := m.logViewerVisibleLines()
				max := len(m.logLines) - vis
				if max < 0 {
					max = 0
				}
				m.logScroll += vis
				if m.logScroll > max {
					m.logScroll = max
				}
				return m, nil
			case "home", "g":
				m.logScroll = 0
				return m, nil
			case "end", "G":
				vis := m.logViewerVisibleLines()
				max := len(m.logLines) - vis
				if max < 0 {
					max = 0
				}
				m.logScroll = max
				return m, nil
			}
			return m, nil
		}
		if m.detail && (m.logPhase == logPhaseMenuTarget || m.logPhase == logPhaseMenuBackend) {
			switch m.logPhase {
			case logPhaseMenuTarget:
				switch msg.String() {
				case "s", "S":
					m.logTarget = "sub"
					m.logPhase = logPhaseMenuBackend
					m.err = nil
					return m, nil
				case "p", "P":
					m.logTarget = "pub"
					m.logPhase = logPhaseMenuBackend
					m.err = nil
					return m, nil
				case "b", "B":
					m.logTarget = "both"
					m.logPhase = logPhaseMenuBackend
					m.err = nil
					return m, nil
				case "esc":
					m.logPhase = logPhaseNone
					m.logTarget = ""
					m.err = nil
					return m, nil
				case "q", "ctrl+c":
					return m, tea.Quit
				}
				return m, nil
			case logPhaseMenuBackend:
				switch msg.String() {
				case "d", "D":
					m.logBuf = ""
					m.err = nil
					if m.logTarget == "both" {
						m.logPhase = logPhaseDockerSubBoth
					} else {
						m.logPhase = logPhaseDocker
					}
					return m, nil
				case "k", "K":
					m.logBuf = ""
					m.logK8sPod = ""
					m.logK8sNS = ""
					m.logK8sContainer = ""
					m.logK8sBothSide = ""
					m.err = nil
					if m.logTarget == "both" {
						m.logK8sBothSide = "sub"
					}
					m.logPhase = logPhaseK8sPod
					return m, nil
				case "esc":
					m.logPhase = logPhaseMenuTarget
					m.logTarget = ""
					m.err = nil
					return m, nil
				case "q", "ctrl+c":
					return m, tea.Quit
				}
				return m, nil
			}
		}
		if m.logPhase != logPhaseNone && m.logPhase != logPhaseMenuTarget && m.logPhase != logPhaseMenuBackend {
			switch msg.Type {
			case tea.KeyEnter:
				switch m.logPhase {
				case logPhaseDocker:
					if strings.TrimSpace(m.logBuf) == "" {
						m.err = fmt.Errorf("enter a Docker container name or ID")
						return m, nil
					}
					m.err = nil
					return m, m.fetchDockerLogs()
				case logPhaseDockerSubBoth:
					if strings.TrimSpace(m.logBuf) == "" {
						m.err = fmt.Errorf("enter subscriber container name or ID")
						return m, nil
					}
					m.err = nil
					m.logDockerSub = m.logBuf
					m.logBuf = ""
					m.logPhase = logPhaseDockerPubBoth
					return m, nil
				case logPhaseDockerPubBoth:
					if strings.TrimSpace(m.logBuf) == "" {
						m.err = fmt.Errorf("enter publisher container name or ID")
						return m, nil
					}
					m.err = nil
					m.logDockerPub = m.logBuf
					m.logBuf = ""
					return m, m.fetchDockerLogsDual()
				case logPhaseK8sPod:
					if strings.TrimSpace(m.logBuf) == "" {
						m.err = fmt.Errorf("enter a pod name (or resource/name, e.g. deployment/foo)")
						return m, nil
					}
					m.err = nil
					m.logK8sPod = m.logBuf
					m.logBuf = ""
					m.logPhase = logPhaseK8sNs
					return m, nil
				case logPhaseK8sNs:
					m.logK8sNS = m.logBuf
					m.logBuf = ""
					m.logPhase = logPhaseK8sContainer
					return m, nil
				case logPhaseK8sContainer:
					m.logK8sContainer = m.logBuf
					m.logBuf = ""
					if m.logTarget == "both" && m.logK8sBothSide == "sub" {
						m.logK8sSubPod = m.logK8sPod
						m.logK8sSubNs = m.logK8sNS
						m.logK8sSubCt = m.logK8sContainer
						m.logK8sPod = ""
						m.logK8sNS = ""
						m.logK8sContainer = ""
						m.logK8sBothSide = "pub"
						m.logPhase = logPhaseK8sPod
						return m, nil
					}
					if m.logTarget == "both" && m.logK8sBothSide == "pub" {
						m.logK8sPubPod = m.logK8sPod
						m.logK8sPubNs = m.logK8sNS
						m.logK8sPubCt = m.logK8sContainer
						m.logK8sPod = ""
						m.logK8sNS = ""
						m.logK8sContainer = ""
						return m, m.fetchKubectlLogsDual()
					}
					return m, m.fetchKubectlLogs()
				}
				return m, nil
			case tea.KeyEsc:
				m.logPhase = logPhaseNone
				m.logBuf = ""
				m.logTarget = ""
				m.logDockerSub = ""
				m.logDockerPub = ""
				m.logK8sPod = ""
				m.logK8sNS = ""
				m.logK8sContainer = ""
				m.logK8sBothSide = ""
				m.logK8sSubPod = ""
				m.logK8sSubNs = ""
				m.logK8sSubCt = ""
				m.logK8sPubPod = ""
				m.logK8sPubNs = ""
				m.logK8sPubCt = ""
				m.err = nil
				return m, nil
			case tea.KeyBackspace:
				if len(m.logBuf) > 0 {
					rs := []rune(m.logBuf)
					m.logBuf = string(rs[:len(rs)-1])
				}
				return m, nil
			case tea.KeySpace:
				m.logBuf += " "
				return m, nil
			case tea.KeyRunes:
				m.logBuf += string(msg.Runes)
				return m, nil
			case tea.KeyCtrlC:
				return m, tea.Quit
			}
			if msg.String() == "q" {
				return m, tea.Quit
			}
			return m, nil
		}
		if m.detail && m.advancePrompt {
			switch msg.Type {
			case tea.KeyEnter:
				if strings.TrimSpace(m.advanceLSNInput) == "" {
					m.err = fmt.Errorf("enter a target LSN (e.g. 1E2/49643728)")
					return m, nil
				}
				m.err = nil
				return m, m.advanceOriginRun()
			case tea.KeyEsc:
				m.advancePrompt = false
				m.advanceLSNInput = ""
				m.err = nil
				return m, nil
			case tea.KeyBackspace:
				if len(m.advanceLSNInput) > 0 {
					rs := []rune(m.advanceLSNInput)
					m.advanceLSNInput = string(rs[:len(rs)-1])
				}
				return m, nil
			case tea.KeySpace:
				m.advanceLSNInput += " "
				return m, nil
			case tea.KeyRunes:
				m.advanceLSNInput += string(msg.Runes)
				return m, nil
			case tea.KeyCtrlC:
				return m, tea.Quit
			}
			if msg.String() == "q" {
				return m, tea.Quit
			}
			return m, nil
		}
		if m.detail && m.slotCreatePrompt {
			switch msg.Type {
			case tea.KeyEnter:
				if strings.TrimSpace(m.slotCreateInput) == "" {
					m.err = fmt.Errorf("enter a slot name to create on the publisher")
					return m, nil
				}
				m.err = nil
				return m, m.createPublisherSlotRun()
			case tea.KeyEsc:
				m.slotCreatePrompt = false
				m.slotCreateInput = ""
				m.err = nil
				return m, nil
			case tea.KeyBackspace:
				if len(m.slotCreateInput) > 0 {
					rs := []rune(m.slotCreateInput)
					m.slotCreateInput = string(rs[:len(rs)-1])
				}
				return m, nil
			case tea.KeySpace:
				m.slotCreateInput += " "
				return m, nil
			case tea.KeyRunes:
				m.slotCreateInput += string(msg.Runes)
				return m, nil
			case tea.KeyCtrlC:
				return m, tea.Quit
			}
			if msg.String() == "q" {
				return m, tea.Quit
			}
			return m, nil
		}
		if m.detail && m.slotSetPrompt {
			switch msg.Type {
			case tea.KeyEnter:
				if strings.TrimSpace(m.slotNameInput) == "" {
					m.err = fmt.Errorf("enter a replication slot name")
					return m, nil
				}
				m.err = nil
				return m, m.setSlotNameRun()
			case tea.KeyEsc:
				m.slotSetPrompt = false
				m.slotNameInput = ""
				m.err = nil
				return m, nil
			case tea.KeyBackspace:
				if len(m.slotNameInput) > 0 {
					rs := []rune(m.slotNameInput)
					m.slotNameInput = string(rs[:len(rs)-1])
				}
				return m, nil
			case tea.KeySpace:
				m.slotNameInput += " "
				return m, nil
			case tea.KeyRunes:
				m.slotNameInput += string(msg.Runes)
				return m, nil
			case tea.KeyCtrlC:
				return m, tea.Quit
			}
			if msg.String() == "q" {
				return m, tea.Quit
			}
			return m, nil
		}
		if m.detail && m.slotNoneConfirm {
			switch msg.String() {
			case "q", "ctrl+c":
				return m, tea.Quit
			case "y", "enter":
				return m, m.setSlotNoneRun()
			case "c", "esc":
				m.slotNoneConfirm = false
				m.err = nil
				return m, nil
			}
			return m, nil
		}
		if m.detail && m.slotDeleteConfirm {
			switch msg.String() {
			case "q", "ctrl+c":
				return m, tea.Quit
			case "y", "enter":
				return m, m.dropPublisherSlotRun()
			case "c", "esc":
				m.slotDeleteConfirm = false
				m.err = nil
				return m, nil
			}
			return m, nil
		}
		if m.detail {
			switch msg.String() {
			case "q", "ctrl+c":
				return m, tea.Quit
			case "esc":
				m.detail = false
				m.detailSubname = ""
				m.detailReplicationOrigin = ""
				m.detailPrimarySlotName = ""
				m.slotNoneConfirm = false
				m.slotSetPrompt = false
				m.slotNameInput = ""
				m.advancePrompt = false
				m.advanceLSNInput = ""
				m.slotDeleteConfirm = false
				m.slotCreatePrompt = false
				m.slotCreateInput = ""
				m.logPhase = logPhaseNone
				m.logBuf = ""
				m.logTarget = ""
				m.logDockerSub = ""
				m.logDockerPub = ""
				m.logK8sPod = ""
				m.logK8sNS = ""
				m.logK8sContainer = ""
				m.logK8sBothSide = ""
				m.logK8sSubPod = ""
				m.logK8sSubNs = ""
				m.logK8sSubCt = ""
				m.logK8sPubPod = ""
				m.logK8sPubNs = ""
				m.logK8sPubCt = ""
				return m, nil
			case "r":
				return m, m.refetchDetail()
			case "p":
				return m, m.refreshPublication()
			case "d":
				return m, m.disableSubscription()
			case "n":
				if m.detailSubEnabled {
					m.err = fmt.Errorf("subscription must be disabled first (press d)")
					return m, nil
				}
				m.err = nil
				m.slotNoneConfirm = true
				m.slotSetPrompt = false
				m.advancePrompt = false
				m.slotDeleteConfirm = false
				m.slotCreatePrompt = false
				return m, nil
			case "s":
				if m.detailSubEnabled {
					m.err = fmt.Errorf("subscription must be disabled first (press d) to change slot_name")
					return m, nil
				}
				m.err = nil
				m.slotSetPrompt = true
				m.slotNameInput = ""
				m.slotNoneConfirm = false
				m.advancePrompt = false
				m.slotDeleteConfirm = false
				m.slotCreatePrompt = false
				return m, nil
			case "a":
				if m.detailSubEnabled {
					m.err = fmt.Errorf("subscription must be disabled first (press d) to advance origin")
					return m, nil
				}
				if strings.TrimSpace(m.detailReplicationOrigin) == "" {
					m.err = fmt.Errorf("no replication origin name (missing pg_subscription row)")
					return m, nil
				}
				m.err = nil
				m.advancePrompt = true
				m.advanceLSNInput = ""
				m.slotSetPrompt = false
				m.slotNoneConfirm = false
				m.slotDeleteConfirm = false
				m.slotCreatePrompt = false
				return m, nil
			case "D":
				if !m.hasPrimaryURL() {
					m.err = fmt.Errorf("set primary JDBC in config for this environment")
					return m, nil
				}
				if strings.TrimSpace(m.detailPrimarySlotName) == "" {
					m.err = fmt.Errorf("no primary slot name to drop")
					return m, nil
				}
				m.err = nil
				m.slotDeleteConfirm = true
				m.slotNoneConfirm = false
				m.slotSetPrompt = false
				m.advancePrompt = false
				m.slotCreatePrompt = false
				return m, nil
			case "C":
				if !m.hasPrimaryURL() {
					m.err = fmt.Errorf("set primary JDBC in config for this environment")
					return m, nil
				}
				m.err = nil
				m.slotCreatePrompt = true
				m.slotCreateInput = ""
				m.slotDeleteConfirm = false
				m.slotNoneConfirm = false
				m.slotSetPrompt = false
				m.advancePrompt = false
				return m, nil
			case "R":
				return m, m.restartSubscription()
			case "l":
				if m.advancePrompt || m.slotSetPrompt || m.slotCreatePrompt {
					return m, nil
				}
				m.err = nil
				m.logPhase = logPhaseMenuTarget
				m.logTarget = ""
				m.logBuf = ""
				m.logDockerSub = ""
				m.logDockerPub = ""
				m.logK8sPod = ""
				m.logK8sNS = ""
				m.logK8sContainer = ""
				m.logK8sBothSide = ""
				m.slotNoneConfirm = false
				m.slotSetPrompt = false
				m.slotNameInput = ""
				m.advancePrompt = false
				m.advanceLSNInput = ""
				m.slotDeleteConfirm = false
				m.slotCreatePrompt = false
				m.slotCreateInput = ""
				return m, nil
			}
			return m, nil
		}
		switch msg.String() {
		case "q", "ctrl+c":
			return m, tea.Quit
		case "r":
			return m, m.refresh()
		case "[", "{":
			if len(m.cfg.Environments) == 0 {
				return m, nil
			}
			m.envIdx--
			if m.envIdx < 0 {
				m.envIdx = len(m.cfg.Environments) - 1
			}
			m.cur, m.scroll = 0, 0
			return m, m.refresh()
		case "]", "}":
			if len(m.cfg.Environments) == 0 {
				return m, nil
			}
			m.envIdx = (m.envIdx + 1) % len(m.cfg.Environments)
			m.cur, m.scroll = 0, 0
			return m, m.refresh()
		case "up", "k":
			if m.cur > 0 {
				m.cur--
				m.clampScroll()
			}
			return m, nil
		case "down", "j":
			if m.cur < len(m.table.Rows)-1 {
				m.cur++
				m.clampScroll()
			}
			return m, nil
		case "enter":
			return m, m.openDetail()
		}
		return m, nil
	}
	return m, nil
}

func (m *Model) clampScroll() {
	vis := m.tableVisibleRows()
	if vis <= 0 {
		return
	}
	max := len(m.table.Rows) - vis
	if max < 0 {
		max = 0
	}
	if m.scroll > max {
		m.scroll = max
	}
	if m.cur < m.scroll {
		m.scroll = m.cur
	}
	if m.cur >= m.scroll+vis {
		m.scroll = m.cur - vis + 1
	}
}

func (m Model) tableVisibleRows() int {
	inner := m.h - 6
	if inner < 1 {
		return 0
	}
	lagN := len(m.lag)
	if lagN > inner/2 {
		lagN = inner / 2
	}
	if lagN < 0 {
		lagN = 0
	}
	tv := inner - lagN
	if tv < 1 {
		tv = 1
	}
	return tv
}

func (m Model) lagVisibleLines() int {
	inner := m.h - 6
	if inner < 1 {
		return 0
	}
	lagN := len(m.lag)
	maxLag := inner / 2
	if lagN > maxLag {
		lagN = maxLag
	}
	return lagN
}

func (m Model) View() string {
	if m.w <= 0 {
		return ""
	}
	title := lipgloss.NewStyle().Bold(true)
	subtle := lipgloss.NewStyle().Foreground(lipgloss.Color("8"))

	if m.logsView {
		return m.logViewerView(title, subtle)
	}

	if m.detail {
		return m.detailView(title, subtle)
	}

	var b strings.Builder
	env := envName(m)
	b.WriteString(fmt.Sprintf("pg-logical-repl  env=%s  %d/%d  [{/}]  r refresh  q quit  arrows  enter detail", env, m.envIdx+1, len(m.cfg.Environments)))
	b.WriteString("\n")
	b.WriteString(strings.Repeat("─", m.w))
	b.WriteString("\n")
	b.WriteString(title.Render(" LAG (primary slot vs subscriber apply)"))
	b.WriteString("\n")

	lagV := m.lagVisibleLines()
	for i := 0; i < lagV && i < len(m.lag); i++ {
		b.WriteString(truncate(lagLine(m.lag[i], m.w), m.w))
		b.WriteString("\n")
	}
	if len(m.lag) == 0 {
		b.WriteString("  (no subscriptions / slots matched by name)\n")
	}

	b.WriteString(strings.Repeat("─", m.w))
	b.WriteString("\n")
	subJ := ""
	if len(m.cfg.Environments) > 0 {
		subJ = db.MaskJDBC(m.cfg.Environments[m.envIdx].Subscriber)
	}
	b.WriteString(title.Render(" pg_stat_subscription  " + subJ))
	b.WriteString("\n")

	if len(m.table.Columns) == 0 {
		b.WriteString("(no rows)\n")
	} else {
		b.WriteString(truncate(strings.Join(m.table.Columns, "  "), m.w))
		b.WriteString("\n")
		vis := m.tableVisibleRows()
		end := m.scroll + vis
		if end > len(m.table.Rows) {
			end = len(m.table.Rows)
		}
		for i := m.scroll; i < end; i++ {
			prefix := "  "
			if i == m.cur {
				prefix = "> "
			}
			line := formatTableRow(m.table.Columns, m.table.Rows[i], m.w-lipgloss.Width(prefix))
			row := prefix + line
			if i == m.cur {
				row = lipgloss.NewStyle().Reverse(true).Render(truncate(row, m.w))
			} else {
				row = truncate(row, m.w)
			}
			b.WriteString(row)
			b.WriteString("\n")
		}
	}
	if m.err != nil {
		b.WriteString(lipgloss.NewStyle().Foreground(lipgloss.Color("9")).Render(m.err.Error()))
		b.WriteString("\n")
	}
	return b.String()
}

func (m Model) logViewerVisibleLines() int {
	inner := m.h - 7
	if inner < 1 {
		return 1
	}
	return inner
}

func (m Model) logViewerVisibleLinesDual() int {
	inner := m.h - 9
	if inner < 1 {
		return 1
	}
	return inner
}

func (m Model) logViewerView(title, subtle lipgloss.Style) string {
	if m.logDual {
		return m.logViewerViewDual(title, subtle)
	}
	var b strings.Builder
	b.WriteString(title.Render(m.logTitle))
	b.WriteString(subtle.Render(fmt.Sprintf("  tail=%d  Esc close  j/k  PgUp/PgDn  Home/End  q quit", logs.DefaultTailLines)))
	b.WriteString("\n")
	b.WriteString(strings.Repeat("─", m.w))
	b.WriteString("\n")
	vis := m.logViewerVisibleLines()
	lines := m.logLines
	if lines == nil {
		lines = []string{}
	}
	start := m.logScroll
	end := start + vis
	if end > len(lines) {
		end = len(lines)
	}
	for i := start; i < end; i++ {
		b.WriteString(truncate(lines[i], m.w))
		b.WriteString("\n")
	}
	if len(lines) > 0 {
		footer := fmt.Sprintf("— %d–%d of %d —", start+1, end, len(lines))
		b.WriteString(subtle.Render(truncate(footer, m.w)))
		b.WriteString("\n")
	}
	if m.err != nil {
		b.WriteString(lipgloss.NewStyle().Foreground(lipgloss.Color("9")).Render(truncate(m.err.Error(), m.w)))
		b.WriteString("\n")
	}
	return b.String()
}

func (m Model) logViewerViewDual(title, subtle lipgloss.Style) string {
	gap := " │ "
	gw := lipgloss.Width(gap)
	leftW := (m.w - gw) / 2
	rightW := m.w - gw - leftW
	if leftW < 8 {
		leftW = 8
		rightW = m.w - gw - leftW
	}
	if rightW < 8 {
		rightW = 8
		leftW = m.w - gw - rightW
	}

	vis := m.logViewerVisibleLinesDual()
	ll := m.logLinesLeft
	if ll == nil {
		ll = []string{}
	}
	lr := m.logLinesRight
	if lr == nil {
		lr = []string{}
	}

	paneMark := func(side int) string {
		if m.logScrollPane == side {
			return " ◀"
		}
		return ""
	}
	leftHdr := title.Render(truncate(m.logTitleLeft+paneMark(0), leftW))
	rightHdr := title.Render(truncate(m.logTitleRight+paneMark(1), rightW))

	var b strings.Builder
	b.WriteString(subtle.Render(fmt.Sprintf("tail=%d  Tab switch pane  Esc close  j/k  PgUp/PgDn  Home/End  q quit", logs.DefaultTailLines)))
	b.WriteString("\n")
	b.WriteString(strings.Repeat("─", m.w))
	b.WriteString("\n")
	row := lipgloss.JoinHorizontal(lipgloss.Top,
		lipgloss.NewStyle().Width(leftW).Align(lipgloss.Left).Render(leftHdr),
		gap,
		lipgloss.NewStyle().Width(rightW).Align(lipgloss.Left).Render(rightHdr),
	)
	b.WriteString(truncate(row, m.w))
	b.WriteString("\n")
	b.WriteString(strings.Repeat("─", m.w))
	b.WriteString("\n")

	sl := m.logScrollLeft
	sr := m.logScrollRight
	el := sl + vis
	if el > len(ll) {
		el = len(ll)
	}
	er := sr + vis
	if er > len(lr) {
		er = len(lr)
	}
	n := vis
	for i := 0; i < n; i++ {
		var lineL, lineR string
		if sl+i < len(ll) {
			lineL = ll[sl+i]
		}
		if sr+i < len(lr) {
			lineR = lr[sr+i]
		}
		row := lipgloss.JoinHorizontal(lipgloss.Top,
			lipgloss.NewStyle().Width(leftW).Align(lipgloss.Left).Render(truncate(lineL, leftW)),
			gap,
			lipgloss.NewStyle().Width(rightW).Align(lipgloss.Left).Render(truncate(lineR, rightW)),
		)
		b.WriteString(truncate(row, m.w))
		b.WriteString("\n")
	}
	fl := "0 lines"
	if len(ll) > 0 {
		fl = fmt.Sprintf("%d–%d/%d", sl+1, el, len(ll))
	}
	fr := "0 lines"
	if len(lr) > 0 {
		fr = fmt.Sprintf("%d–%d/%d", sr+1, er, len(lr))
	}
	foot := lipgloss.JoinHorizontal(lipgloss.Top,
		lipgloss.NewStyle().Width(leftW).Align(lipgloss.Left).Render(subtle.Render(fl)),
		gap,
		lipgloss.NewStyle().Width(rightW).Align(lipgloss.Left).Render(subtle.Render(fr)),
	)
	b.WriteString(truncate(foot, m.w))
	b.WriteString("\n")
	if m.err != nil {
		b.WriteString(lipgloss.NewStyle().Foreground(lipgloss.Color("9")).Render(truncate(m.err.Error(), m.w)))
		b.WriteString("\n")
	}
	return b.String()
}

func (m Model) logPromptOverlay() string {
	var b strings.Builder
	b.WriteString(strings.Repeat("─", m.w))
	b.WriteString("\n")
	cyan := lipgloss.NewStyle().Foreground(lipgloss.Color("6")).Bold(true)
	dim := lipgloss.NewStyle().Foreground(lipgloss.Color("8"))
	switch m.logPhase {
	case logPhaseMenuTarget:
		b.WriteString(cyan.Render("Logs — which side?"))
		b.WriteString("\n")
		b.WriteString(dim.Render("[s] subscriber  [p] publisher  [b] both (side by side)  Esc cancel"))
	case logPhaseMenuBackend:
		b.WriteString(cyan.Render("Logs — "))
		switch m.logTarget {
		case "sub":
			b.WriteString(cyan.Render("subscriber only"))
		case "pub":
			b.WriteString(cyan.Render("publisher only"))
		case "both":
			b.WriteString(cyan.Render("subscriber + publisher"))
		}
		b.WriteString("\n")
		b.WriteString(dim.Render("[d] docker  [k] kubectl  Esc back"))
	case logPhaseDocker:
		b.WriteString(cyan.Render("Docker — "))
		if m.logTarget == "sub" {
			b.WriteString(cyan.Render("subscriber container"))
		} else {
			b.WriteString(cyan.Render("publisher container"))
		}
		b.WriteString("\n")
		b.WriteString(dim.Render(fmt.Sprintf("docker logs --tail %d <container>", logs.DefaultTailLines)))
		b.WriteString("\n")
		b.WriteString(truncate("> "+m.logBuf, m.w))
	case logPhaseDockerSubBoth:
		b.WriteString(cyan.Render("Docker — subscriber container (first of two)"))
		b.WriteString("\n")
		b.WriteString(dim.Render(fmt.Sprintf("docker logs --tail %d <container>", logs.DefaultTailLines)))
		b.WriteString("\n")
		b.WriteString(truncate("> "+m.logBuf, m.w))
	case logPhaseDockerPubBoth:
		b.WriteString(cyan.Render("Docker — publisher container (second of two)"))
		b.WriteString("\n")
		b.WriteString(dim.Render(fmt.Sprintf("subscriber: %s", truncate(m.logDockerSub, 40))))
		b.WriteString("\n")
		b.WriteString(truncate("> "+m.logBuf, m.w))
	case logPhaseK8sPod:
		b.WriteString(cyan.Render("kubectl — pod name"))
		if m.logTarget == "both" {
			if m.logK8sBothSide == "pub" {
				b.WriteString(cyan.Render(" (publisher)"))
			} else {
				b.WriteString(cyan.Render(" (subscriber)"))
			}
		} else if m.logTarget == "sub" {
			b.WriteString(cyan.Render(" (subscriber)"))
		} else if m.logTarget == "pub" {
			b.WriteString(cyan.Render(" (publisher)"))
		}
		b.WriteString("\n")
		b.WriteString(dim.Render("Next: optional namespace, then optional container (-c)."))
		b.WriteString("\n")
		b.WriteString(truncate("> "+m.logBuf, m.w))
	case logPhaseK8sNs:
		b.WriteString(cyan.Render("Pod: "))
		b.WriteString(truncate(m.logK8sPod, m.w-20))
		b.WriteString("\n")
		b.WriteString(dim.Render("Namespace (empty = default). Enter to continue."))
		b.WriteString("\n")
		b.WriteString(truncate("> "+m.logBuf, m.w))
	case logPhaseK8sContainer:
		b.WriteString(cyan.Render("Pod: "))
		b.WriteString(truncate(m.logK8sPod, m.w-30))
		if strings.TrimSpace(m.logK8sNS) != "" {
			b.WriteString(dim.Render("  ns: "))
			b.WriteString(truncate(m.logK8sNS, 20))
		}
		b.WriteString("\n")
		b.WriteString(dim.Render("Container if multi-container pod (empty = default). Enter to run kubectl."))
		b.WriteString("\n")
		b.WriteString(truncate("> "+m.logBuf, m.w))
	}
	if m.err != nil {
		b.WriteString("\n")
		b.WriteString(lipgloss.NewStyle().Foreground(lipgloss.Color("9")).Render(truncate(m.err.Error(), m.w)))
	}
	b.WriteString("\n")
	b.WriteString(dim.Render("Esc cancel  Enter next / run"))
	return b.String()
}

func (m Model) hasPrimaryURL() bool {
	if len(m.cfg.Environments) == 0 {
		return false
	}
	return strings.TrimSpace(m.cfg.Environments[m.envIdx].Primary) != ""
}

func (m Model) detailView(title, subtle lipgloss.Style) string {
	var b strings.Builder
	b.WriteString(title.Render(m.detailTitle))
	b.WriteString("\n")
	if m.slotDeleteConfirm {
		b.WriteString(subtle.Render("Esc back  y confirm  c cancel — DROP publisher replication slot"))
	} else if m.slotNoneConfirm {
		b.WriteString(subtle.Render("Esc back  y confirm  c cancel — SET slot_name = NONE"))
	} else if m.advancePrompt {
		b.WriteString(subtle.Render("Esc cancel  Enter confirm  Backspace — pg_replication_origin_advance LSN"))
	} else if m.slotSetPrompt {
		b.WriteString(subtle.Render("Esc cancel  Enter confirm  Backspace — set replication slot name"))
	} else if m.slotCreatePrompt {
		b.WriteString(subtle.Render("Esc cancel  Enter confirm  Backspace — create publisher logical slot"))
	} else {
		hint := "Esc back  r reload  p refresh publication  d disable  R restart replication  l docker/kubectl logs  q quit"
		if !m.detailSubEnabled {
			hint += "  n set slot to NONE  s set slot name  a advance origin LSN"
		}
		if m.hasPrimaryURL() {
			hint += "  D drop publisher slot  C create publisher slot"
		}
		b.WriteString(subtle.Render(hint))
	}
	b.WriteString("\n")
	b.WriteString(strings.Repeat("─", m.w))
	b.WriteString("\n")
	b.WriteString(m.detailBodyTwoColumns())
	if m.err != nil && !m.slotNoneConfirm && !m.slotSetPrompt && !m.advancePrompt && !m.slotDeleteConfirm && !m.slotCreatePrompt && m.logPhase == logPhaseNone {
		b.WriteString(lipgloss.NewStyle().Foreground(lipgloss.Color("9")).Render(m.err.Error()))
		b.WriteString("\n")
	}
	if m.advancePrompt {
		b.WriteString("\n")
		b.WriteString(m.advancePromptView())
	}
	if m.slotSetPrompt {
		b.WriteString("\n")
		b.WriteString(m.slotSetPromptView())
	}
	if m.slotCreatePrompt {
		b.WriteString("\n")
		b.WriteString(m.slotCreatePromptView())
	}
	if m.slotDeleteConfirm {
		b.WriteString("\n")
		b.WriteString(m.slotDeleteModalView())
	}
	if m.slotNoneConfirm {
		b.WriteString("\n")
		b.WriteString(m.slotNoneModalView())
	}
	if m.logPhase != logPhaseNone {
		b.WriteString(m.logPromptOverlay())
	}
	return b.String()
}

func (m Model) detailBodyTwoColumns() string {
	gap := " │ "
	gw := lipgloss.Width(gap)
	leftW := (m.w - gw) / 2
	rightW := m.w - gw - leftW
	if leftW < 10 {
		leftW = 10
		rightW = m.w - gw - leftW
	}
	if rightW < 10 {
		rightW = 10
		leftW = m.w - gw - rightW
	}

	sub := m.detailSubLines
	pub := m.detailPubLines
	if sub == nil {
		sub = []string{}
	}
	if pub == nil {
		pub = []string{}
	}
	hdr := lipgloss.NewStyle().Bold(true)
	leftLines := append([]string{hdr.Render("Subscriber"), strings.Repeat("─", max(2, leftW-2))}, sub...)
	rightLines := append([]string{hdr.Render("Publisher"), strings.Repeat("─", max(2, rightW-2))}, pub...)

	n := max(len(leftLines), len(rightLines))
	var b strings.Builder
	for i := 0; i < n; i++ {
		var l, r string
		if i < len(leftLines) {
			l = leftLines[i]
		}
		if i < len(rightLines) {
			r = rightLines[i]
		}
		row := lipgloss.JoinHorizontal(lipgloss.Top,
			lipgloss.NewStyle().Width(leftW).Align(lipgloss.Left).Render(l),
			gap,
			lipgloss.NewStyle().Width(rightW).Align(lipgloss.Left).Render(r),
		)
		b.WriteString(truncate(row, m.w))
		b.WriteString("\n")
	}
	return b.String()
}

func max(a, b int) int {
	if a > b {
		return a
	}
	return b
}

func (m Model) slotDeleteModalView() string {
	red := lipgloss.NewStyle().Foreground(lipgloss.Color("9")).Bold(true)
	dim := lipgloss.NewStyle().Foreground(lipgloss.Color("8"))
	btn := lipgloss.NewStyle().Foreground(lipgloss.Color("15")).Background(lipgloss.Color("9")).Padding(0, 2).Bold(true)

	sn := strings.TrimSpace(m.detailPrimarySlotName)
	if sn == "" {
		sn = "?"
	}
	sqlLit := "'" + strings.ReplaceAll(sn, "'", "''") + "'"
	var b strings.Builder
	b.WriteString(red.Render("WARNING — drop logical replication slot on publisher"))
	b.WriteString("\n\n")
	b.WriteString(red.Render(fmt.Sprintf(`SELECT pg_drop_replication_slot(%s);`, sqlLit)))
	b.WriteString("\n\n")
	b.WriteString(red.Render("The slot must be inactive (no walsender). Subscribers still using it will"))
	b.WriteString("\n")
	b.WriteString(red.Render("break until you recreate the slot or fix configuration."))
	b.WriteString("\n\n")
	b.WriteString(lipgloss.JoinHorizontal(lipgloss.Top, btn.Render(" Cancel "), "   ", btn.Render(" Confirm ")))
	b.WriteString("\n")
	b.WriteString(dim.Render("  c / Esc          y / Enter"))
	return b.String()
}

func (m Model) slotCreatePromptView() string {
	cyan := lipgloss.NewStyle().Foreground(lipgloss.Color("6")).Bold(true)
	dim := lipgloss.NewStyle().Foreground(lipgloss.Color("8"))
	var b strings.Builder
	b.WriteString(cyan.Render("Create logical replication slot on publisher (plugin pgoutput)"))
	b.WriteString("\n\n")
	b.WriteString(cyan.Render(`SELECT pg_create_logical_replication_slot('<name>', 'pgoutput');`))
	b.WriteString("\n\n")
	b.WriteString(truncate("> "+m.slotCreateInput, m.w))
	b.WriteString("\n")
	if m.err != nil {
		b.WriteString(lipgloss.NewStyle().Foreground(lipgloss.Color("9")).Render(m.err.Error()))
		b.WriteString("\n")
	}
	b.WriteString(dim.Render("Slot name must be valid on the publisher; fails if the slot already exists."))
	return b.String()
}

func (m Model) advancePromptView() string {
	cyan := lipgloss.NewStyle().Foreground(lipgloss.Color("6")).Bold(true)
	dim := lipgloss.NewStyle().Foreground(lipgloss.Color("8"))
	origin := m.detailReplicationOrigin
	if origin == "" {
		origin = "?"
	}
	var b strings.Builder
	b.WriteString(cyan.Render("Advance replication origin (subscriber)"))
	b.WriteString("\n\n")
	b.WriteString(fmt.Sprintf("SELECT pg_replication_origin_advance('%s', '<LSN>'::pg_lsn);\n\n", origin))
	b.WriteString(truncate("> "+m.advanceLSNInput, m.w))
	b.WriteString("\n")
	if m.err != nil {
		b.WriteString(lipgloss.NewStyle().Foreground(lipgloss.Color("9")).Render(m.err.Error()))
		b.WriteString("\n")
	}
	b.WriteString(dim.Render("Paste or type LSN (e.g. 0/1A2B3C4D). Dangerous if wrong — use only when you know the target."))
	return b.String()
}

func (m Model) slotNoneModalView() string {
	red := lipgloss.NewStyle().Foreground(lipgloss.Color("9")).Bold(true)
	dim := lipgloss.NewStyle().Foreground(lipgloss.Color("8"))
	btn := lipgloss.NewStyle().Foreground(lipgloss.Color("15")).Background(lipgloss.Color("9")).Padding(0, 2).Bold(true)

	sn := m.detailSubname
	if sn == "" {
		sn = "?"
	}
	var b strings.Builder
	b.WriteString(red.Render("WARNING — detach logical replication slot"))
	b.WriteString("\n\n")
	b.WriteString(red.Render(fmt.Sprintf(`ALTER SUBSCRIPTION "%s" SET (slot_name = NONE)`, sn)))
	b.WriteString("\n\n")
	b.WriteString(red.Render("The subscriber will no longer reference the publisher logical slot. The slot on"))
	b.WriteString("\n")
	b.WriteString(red.Render("the primary may remain until you DROP REPLICATION SLOT or recreate the subscription."))
	b.WriteString("\n\n")
	b.WriteString(lipgloss.JoinHorizontal(lipgloss.Top, btn.Render(" Cancel "), "   ", btn.Render(" Confirm ")))
	b.WriteString("\n")
	b.WriteString(dim.Render("  c / Esc          y / Enter"))
	return b.String()
}

func (m Model) slotSetPromptView() string {
	cyan := lipgloss.NewStyle().Foreground(lipgloss.Color("6")).Bold(true)
	dim := lipgloss.NewStyle().Foreground(lipgloss.Color("8"))
	sn := m.detailSubname
	if sn == "" {
		sn = "?"
	}
	var b strings.Builder
	b.WriteString(cyan.Render("Set replication slot name (publisher must have this logical slot)"))
	b.WriteString("\n\n")
	b.WriteString(fmt.Sprintf("Subscription: %s\n", sn))
	b.WriteString("\n")
	b.WriteString(cyan.Render("ALTER SUBSCRIPTION \"" + sn + "\" SET (slot_name = '…')"))
	b.WriteString("\n\n")
	b.WriteString(truncate("> "+m.slotNameInput, m.w))
	b.WriteString("\n")
	if m.err != nil {
		b.WriteString(lipgloss.NewStyle().Foreground(lipgloss.Color("9")).Render(m.err.Error()))
		b.WriteString("\n")
	}
	b.WriteString(dim.Render("Slot name: letters, digits, underscore (see PostgreSQL replication slot rules)."))
	return b.String()
}

func envName(m Model) string {
	if len(m.cfg.Environments) == 0 {
		return "?"
	}
	return m.cfg.Environments[m.envIdx].Name
}

func lagLine(r db.LagRow, w int) string {
	p := "—"
	if r.PrimaryReplicationLag != nil {
		p = db.FormatBytes(*r.PrimaryReplicationLag)
	}
	a := "—"
	if r.SubscriberApplyLag != nil {
		a = db.FormatBytes(*r.SubscriberApplyLag)
	}
	var s string
	if w >= 72 {
		s = fmt.Sprintf("  %-12s  %-20s  primary %s  apply %s", r.Environment, r.SubscriptionName, p, a)
	} else {
		s = fmt.Sprintf("  %s  %s  p:%s  a:%s", r.Environment, r.SubscriptionName, p, a)
	}
	return truncate(s, w)
}

func truncate(s string, w int) string {
	if w <= 0 {
		return ""
	}
	if len(s) <= w {
		return s
	}
	if w == 1 {
		return "…"
	}
	return s[:w-1] + "…"
}

func formatTableRow(cols []string, vals []string, w int) string {
	if len(cols) == 0 || w <= 0 {
		return ""
	}
	n := len(cols)
	sep := 1
	usable := w - (n-1)*sep
	if usable < n {
		usable = n
	}
	base := usable / n
	extra := usable % n
	parts := make([]string, n)
	for i := 0; i < n; i++ {
		wi := base
		if i < extra {
			wi++
		}
		raw := cols[i] + "=" + vals[i]
		parts[i] = padOrTrunc(raw, wi)
	}
	return strings.Join(parts, " ")
}

func padOrTrunc(s string, maxLen int) string {
	if maxLen <= 0 {
		return ""
	}
	if len(s) <= maxLen {
		return s + strings.Repeat(" ", maxLen-len(s))
	}
	if maxLen == 1 {
		return "…"
	}
	return s[:maxLen-1] + "…"
}
