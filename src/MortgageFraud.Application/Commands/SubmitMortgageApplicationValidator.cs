using FluentValidation;

namespace MortgageFraud.Application.Commands;

public sealed class SubmitMortgageApplicationValidator : AbstractValidator<SubmitMortgageApplicationCommand>
{
    public SubmitMortgageApplicationValidator()
    {
        RuleFor(x => x.ApplicantId)
            .NotEmpty().WithMessage("ApplicantId is required.")
            .MaximumLength(100).WithMessage("ApplicantId must not exceed 100 characters.");

        RuleFor(x => x.SsnHash)
            .NotEmpty().WithMessage("SSN hash is required.")
            .Length(64).WithMessage("SSN hash must be a 64-character HMAC-SHA256 hex digest.");

        RuleFor(x => x.FullName)
            .NotEmpty().WithMessage("FullName is required.")
            .MaximumLength(200).WithMessage("FullName must not exceed 200 characters.");

        RuleFor(x => x.Income)
            .GreaterThanOrEqualTo(0).WithMessage("Income cannot be negative.");

        RuleFor(x => x.PropertyAddress)
            .NotEmpty().WithMessage("PropertyAddress is required.")
            .MaximumLength(500).WithMessage("PropertyAddress must not exceed 500 characters.");

        RuleFor(x => x.LoanAmount)
            .GreaterThan(0).WithMessage("LoanAmount must be positive.");

        RuleFor(x => x.SubmissionTimestamp)
            .NotEqual(default(DateTime)).WithMessage("SubmissionTimestamp is required.")
            .LessThanOrEqualTo(_ => DateTime.UtcNow.AddMinutes(5))
            .WithMessage("SubmissionTimestamp cannot be in the future.");

        RuleFor(x => x.GeoLocation)
            .NotNull().WithMessage("GeoLocation is required.");

        RuleFor(x => x.GeoLocation.CountryCode)
            .NotEmpty().Length(2).WithMessage("CountryCode must be a 2-character ISO code.")
            .When(x => x.GeoLocation is not null);
    }
}
