% CLI entrypoint for /usr/local/bin/mdm_fit.
args = argv();

if (isempty(args))
    mdm_fit('--help');
    exit(0);
end

if (numel(args) == 1 && any(strcmp(args{1}, {'--help', '-help', '-h'})))
    mdm_fit('--help');
    exit(0);
end

status = mdm_fit(args{:});
if (~status)
    exit(1);
end
exit(0);
