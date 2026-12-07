% System-wide GNU Octave initialization for md-dmri.
% Sourced from /etc/octaverc so no writable /home directory is required.

if (exist('/opt/md-dmri/octave_compat', 'dir'))
    __md_dmri_prev_shadow = warning('query', 'Octave:shadowed-function');
    warning('off', 'Octave:shadowed-function');
    __md_dmri_pkgs = {'struct', 'io', 'statistics', 'optim', 'image', 'signal'};
    for __md_dmri_k = 1:numel(__md_dmri_pkgs)
        try
            pkg('load', __md_dmri_pkgs{__md_dmri_k});
        catch __md_dmri_err
            warning('md-dmri:pkg-load', ...
                'md-dmri: failed to load Octave package "%s": %s', ...
                __md_dmri_pkgs{__md_dmri_k}, __md_dmri_err.message);
        end
    end
    warning(__md_dmri_prev_shadow.state, 'Octave:shadowed-function');
    clear __md_dmri_prev_shadow __md_dmri_pkgs __md_dmri_k __md_dmri_err;

    addpath('/opt/md-dmri/octave_compat', '-begin');
    setup_paths(0);
end
