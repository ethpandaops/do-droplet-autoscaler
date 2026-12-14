package fakedo

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/digitalocean/godo"
)

var tagPattern = regexp.MustCompile(`^[a-zA-Z0-9_:\-]{1,255}$`)

type Server struct {
	mu       sync.Mutex
	nextID   int
	droplets map[int]*godo.Droplet
	userData map[int]string
	sizes    []godo.Size
	images   []godo.Image
	vpcs     []godo.VPC
	requests []string
	failing  map[string]bool
	hidden   map[int]bool
}

func New(sizes ...godo.Size) *Server {
	return &Server{nextID: 1000, droplets: map[int]*godo.Droplet{}, userData: map[int]string{}, sizes: sizes, failing: map[string]bool{}, hidden: map[int]bool{}}
}

func (s *Server) Add(d godo.Droplet) godo.Droplet {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.nextID++
	d.ID = s.nextID
	if d.Created == "" {
		d.Created = time.Now().UTC().Format(time.RFC3339)
	}
	if d.Status == "" {
		d.Status = "active"
	}
	s.droplets[d.ID] = &d

	return d
}

func (s *Server) AddImage(image godo.Image) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.images = append(s.images, image)
}

func (s *Server) AddVPC(vpc godo.VPC) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.vpcs = append(s.vpcs, vpc)
}

func (s *Server) Droplets() []godo.Droplet {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []godo.Droplet
	for _, d := range s.droplets {
		out = append(out, *d)
	}
	slices.SortFunc(out, func(a, b godo.Droplet) int { return a.ID - b.ID })

	return out
}

func (s *Server) UserData(id int) string {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.userData[id]
}

func (s *Server) Requests() []string {
	s.mu.Lock()
	defer s.mu.Unlock()

	return slices.Clone(s.requests)
}

func (s *Server) Fail(route string, afterEffect bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.failing[route] = afterEffect
}

func (s *Server) Heal(route string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.failing, route)
}

func (s *Server) Hide(id int, hidden bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.hidden[id] = hidden
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()

	mux := http.NewServeMux()
	mux.HandleFunc("GET /v2/droplets", s.list)
	mux.HandleFunc("GET /v2/droplets/{id}", s.get)
	mux.HandleFunc("POST /v2/droplets", s.create)
	mux.HandleFunc("DELETE /v2/droplets/{id}", s.delete)
	mux.HandleFunc("GET /v2/sizes", func(w http.ResponseWriter, r *http.Request) { page(w, r, "sizes", s.sizes) })
	mux.HandleFunc("GET /v2/images/{ref}", s.image)
	mux.HandleFunc("GET /v2/vpcs", func(w http.ResponseWriter, r *http.Request) { page(w, r, "vpcs", s.vpcs) })

	_, route := mux.Handler(r)
	s.requests = append(s.requests, route)
	afterEffect, failing := s.failing[route]
	switch {
	case r.Header.Get("Authorization") == "":
		writeError(w, http.StatusUnauthorized, "unauthorized")
	case failing && afterEffect:
		mux.ServeHTTP(httptest.NewRecorder(), r)
		writeError(w, http.StatusInternalServerError, "injected failure after the change")
	case failing:
		writeError(w, http.StatusInternalServerError, "injected failure")
	default:
		mux.ServeHTTP(w, r)
	}
}

func (s *Server) list(w http.ResponseWriter, r *http.Request) {
	tag := r.URL.Query().Get("tag_name")
	if tag == "" {
		writeError(w, http.StatusBadRequest, "this fake only lists droplets by tag")
		return
	}
	var out []godo.Droplet
	for _, d := range s.droplets {
		if slices.Contains(d.Tags, tag) && !s.hidden[d.ID] {
			out = append(out, *d)
		}
	}
	slices.SortFunc(out, func(a, b godo.Droplet) int { return a.ID - b.ID })
	page(w, r, "droplets", out)
}

func (s *Server) get(w http.ResponseWriter, r *http.Request) {
	id, _ := strconv.Atoi(r.PathValue("id"))
	d, ok := s.droplets[id]
	if !ok {
		writeError(w, http.StatusNotFound, "The resource you were accessing could not be found.")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"droplet": d})
}

func (s *Server) create(w http.ResponseWriter, r *http.Request) {
	var req createRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if msg := s.validate(req); msg != "" {
		writeError(w, http.StatusUnprocessableEntity, msg)
		return
	}

	var created []*godo.Droplet
	for _, name := range req.Names {
		s.nextID++
		d := &godo.Droplet{
			ID:       s.nextID,
			Name:     name,
			Status:   "new",
			SizeSlug: req.Size,
			Region:   &godo.Region{Slug: req.Region},
			Image:    req.image(),
			Tags:     req.Tags,
			VPCUUID:  req.VPCUUID,
			Created:  time.Now().UTC().Format(time.RFC3339),
		}
		s.droplets[d.ID] = d
		s.userData[d.ID] = req.UserData
		created = append(created, d)
	}
	writeJSON(w, http.StatusAccepted, map[string]any{"droplets": created})
}

type createRequest struct {
	godo.DropletMultiCreateRequest
	Image   json.RawMessage   `json:"image"`
	SSHKeys []json.RawMessage `json:"ssh_keys"`
}

func (r createRequest) image() *godo.Image {
	image := &godo.Image{}
	if json.Unmarshal(r.Image, &image.ID) != nil {
		_ = json.Unmarshal(r.Image, &image.Slug)
	}

	return image
}

func (s *Server) findImage(ref string) *godo.Image {
	for i := range s.images {
		if strconv.Itoa(s.images[i].ID) == ref || s.images[i].Slug != "" && s.images[i].Slug == ref {
			return &s.images[i]
		}
	}

	return nil
}

func (s *Server) image(w http.ResponseWriter, r *http.Request) {
	image := s.findImage(r.PathValue("ref"))
	if image == nil {
		writeError(w, http.StatusNotFound, "The resource you were accessing could not be found.")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"image": image})
}

func (s *Server) validate(req createRequest) string {
	ref := req.image().Slug
	if id := req.image().ID; id != 0 {
		ref = strconv.Itoa(id)
	}
	image := s.findImage(ref)
	sizeIndex := slices.IndexFunc(s.sizes, func(size godo.Size) bool { return size.Slug == req.Size })
	switch {
	case len(req.Names) == 0 || len(req.Names) > 10:
		return fmt.Sprintf("names must hold 1 to 10 names, got %d", len(req.Names))
	case req.Region == "" || ref == "":
		return "region and image are required"
	case sizeIndex < 0:
		return fmt.Sprintf("unknown size %q", req.Size)
	case !slices.Contains(s.sizes[sizeIndex].Regions, req.Region):
		return fmt.Sprintf("size %q is not available in %s", req.Size, req.Region)
	case image == nil || !slices.Contains(image.Regions, req.Region):
		return fmt.Sprintf("image %s is not available in %s", ref, req.Region)
	case req.VPCUUID != "" && !slices.ContainsFunc(s.vpcs, func(v godo.VPC) bool { return v.ID == req.VPCUUID && v.RegionSlug == req.Region }):
		return fmt.Sprintf("no VPC %s in %s", req.VPCUUID, req.Region)
	case len(req.UserData) > 64<<10:
		return "user_data is larger than 64 KiB"
	}
	for _, tag := range req.Tags {
		if !tagPattern.MatchString(tag) {
			return fmt.Sprintf("invalid tag %q", tag)
		}
	}

	return ""
}

func (s *Server) delete(w http.ResponseWriter, r *http.Request) {
	id, _ := strconv.Atoi(r.PathValue("id"))
	if _, ok := s.droplets[id]; !ok {
		writeError(w, http.StatusNotFound, "The resource you were accessing could not be found.")
		return
	}
	delete(s.droplets, id)
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) SetStatus(id int, status string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if d, ok := s.droplets[id]; ok {
		d.Status = status
	}
}

func page[T any](w http.ResponseWriter, r *http.Request, key string, items []T) {
	perPage, _ := strconv.Atoi(r.URL.Query().Get("per_page"))
	if perPage <= 0 || perPage > 200 {
		perPage = 20
	}
	pageNumber, _ := strconv.Atoi(r.URL.Query().Get("page"))
	pageNumber = max(pageNumber, 1)
	start := min((pageNumber-1)*perPage, len(items))
	end := min(start+perPage, len(items))

	pages := map[string]string{}
	if end < len(items) {
		next := *r.URL
		q := next.Query()
		q.Set("page", strconv.Itoa(pageNumber+1))
		next.RawQuery = q.Encode()
		pages["next"] = "http://" + r.Host + next.String()
		last := *r.URL
		q.Set("page", strconv.Itoa((len(items)+perPage-1)/perPage))
		last.RawQuery = q.Encode()
		pages["last"] = "http://" + r.Host + last.String()
	}
	if pageNumber > 1 {
		prev := *r.URL
		q := prev.Query()
		q.Set("page", strconv.Itoa(pageNumber-1))
		prev.RawQuery = q.Encode()
		pages["prev"] = "http://" + r.Host + prev.String()
	}

	writeJSON(w, http.StatusOK, map[string]any{key: items[start:end], "links": map[string]any{"pages": pages}, "meta": map[string]int{"total": len(items)}})
}

func writeError(w http.ResponseWriter, code int, message string) {
	writeJSON(w, code, map[string]string{"id": http.StatusText(code), "message": message})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
