function opt = mdm_opt(opt)
% function opt = mdm_opt(opt)
%
% Modified by NeuroContainers (2026-12-07) to wrap upstream mdm/mdm_opt.m
% (installed as mdm_opt_upstream.m) and populate default fields expected by
% upstream dtd, dti_euler, dtr1d, dtr2d, and dtr1r2d pipelines.

if (nargin < 1), opt.present = 1; end

opt = mdm_opt_upstream(opt);

opt = msf_ensure_field(opt, 'do_bootstrap', 0);
opt = msf_ensure_field(opt, 'do_datafit2chisq', 0);
opt = msf_ensure_field(opt, 'do_m2pdf', 0);
opt = msf_ensure_field(opt, 'xps_merge_clear_s_ind', 0);
end
